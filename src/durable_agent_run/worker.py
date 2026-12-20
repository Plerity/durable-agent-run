"""One worker process for the journal and the baselines: `python -m durable_agent_run.worker ...`.

It runs the agent once from the top and exits. Exit codes: 0 finished, 75 parked
(waiting for an approval; no process is needed), anything else a failure. Progress
goes to stdout as event lines (see `probe.py`); the supervisor in `harness.py`
reads them and may SIGKILL this process at any moment.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import sys
from typing import Any, List, Optional

from .agent import run_agent
from .journal import Journal, JournalContext, Parked
from .models import AnthropicModel, OllamaModel, RecordingModel, ReplayModel
from .naive import DirectContext
from .probe import Probe
from .world import World

EXIT_PARKED = 75


def make_model(spec: str, tape: List[Any], chunk_s: float, record: Optional[str]) -> Any:
    if spec == "replay":
        return ReplayModel(tape, chunk_s)
    kind, _, name = spec.partition(":")
    model: Any = OllamaModel(name) if kind == "ollama" else AnthropicModel(name) if kind == "anthropic" else None
    if model is None:
        raise SystemExit(f"unknown model spec {spec!r}: use replay, ollama:<name> or anthropic:<id>")
    return RecordingModel(model, record) if record else model


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="durable_agent_run.worker")
    ap.add_argument("--impl", choices=("journal", "naive", "restart-keyed"), required=True)
    ap.add_argument("--dir", required=True, help="run directory: journal.db and world.db live here")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--task-file", required=True, help="JSON: {task, tape}")
    ap.add_argument("--arm", default="", help="JSON kill site to stall at, set by the supervisor")
    ap.add_argument("--latency-ms", type=float, default=0.0)
    ap.add_argument("--chunk-ms", type=float, default=0.0)
    ap.add_argument("--legacy", default="", help="comma list of tools whose service ignores idempotency keys")
    ap.add_argument("--model", default="replay")
    ap.add_argument("--record-tape", default="")
    a = ap.parse_args(argv)

    rec = json.loads(Path(a.task_file).read_text())
    task = rec["task"]
    probe = Probe(json.loads(a.arm) if a.arm else None)
    world = World(Path(a.dir), probe=probe, latency_s=a.latency_ms / 1000, legacy_tools=[t for t in a.legacy.split(",") if t])
    world.add_order(task["order"])
    model = make_model(a.model, rec["tape"], a.chunk_ms / 1000, a.record_tape or None)

    journal: Optional[Journal] = None
    if a.impl == "journal":
        journal = Journal(Path(a.dir) / "journal.db", a.run_id, world)
        ctx: Any = JournalContext(a.run_id, journal, world, model, probe)
    else:
        ctx = DirectContext(a.run_id, world, model, probe, keyed=(a.impl == "restart-keyed"))
    try:
        final = asyncio.run(run_agent(ctx, task))
    except Parked:
        probe.emit("parked")
        return EXIT_PARKED
    if journal is not None and "finished" not in journal.ops.get(-1, {}):  # a restart after the row was committed must not fail
        journal.record(-1, "finished", {"final": final})
    (Path(a.dir) / "result.json").write_text(json.dumps({"final": final}))
    probe.emit("finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
