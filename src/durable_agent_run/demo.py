"""`durable-agent-run demo --replay`: one run, killed mid tool call, then the same kill with no journal.

Real worker processes, a real SIGKILL, the real services. Only the model is a
recording, so nothing here needs a model or a network.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import shutil
import tempfile
import time
from typing import Any, Dict, List, Optional, Set

from .harness import Opts, run_process, worker_cmd
from .report import short_table
from .tasks import build_set
from .world import World

KILL = {"op": 3, "site": "service.after_apply"}
WHY = "the payment service has applied the charge; its reply has not come back"


class Narrator:
    """Prints one line per step from the worker's event stream."""

    def __init__(self, tape: List[Dict[str, Any]], pace: float, journal: bool) -> None:
        self.actions = [json.loads(e["text"]) for e in tape]
        self.pace, self.journal = pace, journal
        self.worker = 0
        self.replayed: List[int] = []
        self.in_flight: List[int] = []
        self.seen: Set[int] = set()
        self.model_calls = 0
        self.tokens = 0

    def say(self, text: str) -> None:
        print(text, flush=True)
        time.sleep(self.pace)

    def flush_replayed(self) -> None:
        if self.replayed:
            a, b = self.replayed[0], self.replayed[-1]
            self.say(f"  {'step ' + str(a) if a == b else 'steps ' + str(a) + '-' + str(b)} replayed from the journal: no model call, no token, no tool call")
            self.replayed = []

    def handle(self, ev: Dict[str, Any], _pid: int) -> None:
        kind = ev["ev"]
        if kind == "resume":
            self.in_flight = ev["in_flight"]
            if ev["journal_ops"] + len(self.in_flight):
                self.say(f"  journal holds {ev['journal_ops'] + len(self.in_flight)} steps: {ev['journal_ops']} completed, {len(self.in_flight)} in flight")
        elif kind == "tokens":
            self.tokens += ev["i"] + ev["o"]
        elif kind == "op_replay":
            self.replayed.append(ev["op"])
        elif kind == "op_begin":
            self.flush_replayed()
            op = ev["op"]
            if ev["kind"] == "model":
                act = self.actions[op // 2]
                what = f"model  -> call {act['tool']}" if "tool" in act else "model  -> final answer"
            else:
                what = f"tool   {ev['name']}"
                if self.journal:
                    what += ": request sent again with the same key" if op in self.in_flight else ": intent recorded, request sent"
            note = ""
            if op in self.in_flight:
                note = "   (in flight at the crash)"
            elif op in self.seen:
                note = "   (again)"
            if ev["kind"] == "model":
                self.model_calls += 1
            self.seen.add(op)
            self.say(f"  step {op}  {what}{note}")
        elif kind == "stall":
            self.say(f">>> supervisor: SIGKILL to worker {self.worker}: {WHY}")


def ledger_line(world: World) -> str:
    counts: Dict[str, int] = {}
    for service, kind, _ in world.effect_rows():
        counts[f"{service}/{kind}"] = counts.get(f"{service}/{kind}", 0) + 1
    return ", ".join(f"{n} x {k}" for k, n in sorted(counts.items()))


async def _run(impl: str, rec: Dict[str, Any], work: Path, pace: float) -> World:
    opts = Opts(impl=impl, workdir=work, latency_ms=8, chunk_ms=3)
    run_dir = work / impl
    run_dir.mkdir(parents=True)
    task_file = run_dir / "task.json"
    task_file.write_text(json.dumps(rec))
    nar = Narrator(rec["tape"], pace, journal=(impl == "journal"))
    arm: Optional[Dict[str, Any]] = KILL
    for n in range(1, 4):
        nar.worker = n
        nar.say(f"worker {n} starts" + (" (restart)" if n > 1 else ""))
        inc = await run_process(worker_cmd(opts, run_dir, rec["task"]["task_id"], task_file, arm), run_dir, None, 1, nar.handle)
        nar.flush_replayed()
        arm = None
        if inc.returncode == 0:
            break
    print(f"model calls this run: {nar.model_calls}, tokens spent: {nar.tokens:,}")
    return World(run_dir)


async def play(rec: Dict[str, Any], pace: float, results: Optional[Path]) -> None:
    task = rec["task"]
    print(f"task {task['task_id']}: {task['instruction']}")
    print("model: recorded outputs (replay). Worker: a real process. Kill: a real SIGKILL.\n")
    work = Path(tempfile.mkdtemp(prefix="dar-demo-"))
    try:
        print("== with the journal (implementation 1)")
        w1 = await _run("journal", rec, work, pace)
        print(f"effects ledger: {ledger_line(w1)}   (the service met a repeated key {w1.dedupe_hits()} time)\n")
        print("== the same run, killed at the same point, with no journal (restart from the start)")
        w2 = await _run("naive", rec, work, pace)
        print(f"effects ledger: {ledger_line(w2)}\n")
        w1.close()
        w2.close()
    finally:
        shutil.rmtree(work, ignore_errors=True)
    if results is not None and results.exists():
        result = json.loads(results.read_text())
        meta = result.get("meta", {})
        print(f"== {meta.get('runs', '?')} runs, recorded replies of a rule-based policy, not a model ({results.name}, run {meta.get('run_date', '?')})")
        print("   Each run is killed 1 to 3 times: a step and a position in it are drawn at random, the worker is held there and killed from outside.")
        print(short_table(result, "site"))
        print("Temporal's restart time is mostly a 2 s heartbeat timeout, set once and not tuned, on a development server:")
        print("the two restart figures are not a performance comparison.")
    else:
        print("(no results file found: run `durable-agent-run chaos` to produce the table)")


def run_demo(pace: float, results: Optional[Path]) -> int:
    rec = build_set(11, 5, "demo")[1]  # a bill-and-receipt task, with its tape
    asyncio.run(play(rec, pace, results))
    return 0
