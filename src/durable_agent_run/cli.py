"""Command line: generate task sets, run the chaos harness, print tables, play the demo."""

from __future__ import annotations

import argparse
import asyncio
import datetime
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys
from typing import Any, Dict, List, Optional

from . import __version__
from .harness import Opts, experiment
from .report import KINDS, fill_readme, load
from .world import letters
from .tasks import build_set, read_set, write_set

SETS = {"dev": (11, 30), "eval": (2026, 300)}  # (seed, number of tasks); dev is for building, eval is held out


def _data_path(data: Path, name: str) -> Path:
    return data / f"{name}_tasks.jsonl"


def cmd_generate(a: argparse.Namespace) -> int:
    names = list(SETS) if a.set == "all" else [a.set]
    for name in names:
        seed, n = SETS[name]
        path = _data_path(Path(a.out), name)
        path.parent.mkdir(parents=True, exist_ok=True)
        write_set(path, build_set(seed, n, name))
        print(f"wrote {path} ({n} tasks, seed {seed})")
    return 0


def _source_digest() -> str:
    """One digest over the package's source files, so a results file says which code made it."""
    h = hashlib.sha256()
    for p in sorted(Path(__file__).resolve().parent.glob("*.py")):
        h.update(p.name.encode() + b"\0" + p.read_bytes())
    return h.hexdigest()


def _meta(a: argparse.Namespace, path: Path, n: int) -> Dict[str, Any]:
    meta: Dict[str, Any] = {
        "run_date": datetime.date.today().isoformat(),
        "package_version": __version__,
        "python": platform.python_version(),
        "platform": platform.system(),
        "task_set": a.set,
        "task_file_sha256": "sha256:" + letters(hashlib.sha256(path.read_bytes()).hexdigest()),
        "source_sha256": "sha256:" + letters(_source_digest()),
        "runs": n,
        "seed": a.seed,
        "modes": a.modes,
        "focus": a.focus,
        "legacy_tools": a.legacy,
        "model": a.model if a.model != "replay" else "recorded outputs of a rule-based policy (scripted-policy); no language model",
        "latency_ms": a.latency_ms,
        "chunk_ms": a.chunk_ms,
        "jobs": a.jobs,
    }
    if "temporal" in a.impls:
        import temporalio

        meta["temporalio"] = getattr(temporalio, "__version__", "unknown")
        if a.temporal_bin:
            out = subprocess.run([a.temporal_bin, "--version"], capture_output=True, text=True)
            meta["temporal_dev_server"] = out.stdout.strip()
    return meta


def cmd_chaos(a: argparse.Namespace) -> int:
    path = _data_path(Path(a.data), a.set)
    records = read_set(path)[: a.runs or None]
    impls: List[str] = [i for i in a.impls.split(",") if i]
    modes = [m for m in a.modes.split(",") if m]
    a.impls, a.modes = ",".join(impls), ",".join(modes)
    base = Opts(
        seed=a.seed, legacy=tuple(t for t in a.legacy.split(",") if t), latency_ms=a.latency_ms, chunk_ms=a.chunk_ms,
        model=a.model, workdir=Path(a.workdir), jobs=a.jobs, oracle=a.model != "replay", focus=a.focus,
        record_tapes=a.model != "replay", temporal_bin=a.temporal_bin,
    )  # fmt: skip
    local = [i for i in impls if i != "temporal"]
    result: Dict[str, Any] = {"meta": _meta(a, path, len(records)), "impls": {}}
    if local:
        part = asyncio.run(experiment(records, base, local, modes))
        result["reference"] = part["reference"]
        result["impls"].update(part["impls"])
    if "temporal" in impls:
        from .temporal_impl import temporal_experiment

        part = asyncio.run(temporal_experiment(records, base, modes))
        result.setdefault("reference", part["reference"])
        result["impls"].update(part["impls"])
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")
    print(KINDS["site"](result) if "site" in modes or not modes else KINDS["timed"](result))
    print(f"\nwrote {out}")
    return 0


def cmd_report(a: argparse.Namespace) -> int:
    print(KINDS[a.kind](load(Path(a.results))))
    return 0


def cmd_readme(a: argparse.Namespace) -> int:
    path = Path(a.path)
    old = path.read_text()
    new = fill_readme(old, path.parent)
    if a.write:
        path.write_text(new)
        print(f"updated {path}" if new != old else f"{path} already matches its results files")
        return 0
    print("README tables match the results files" if new == old else "README tables are out of date: run with --write", file=sys.stderr if new != old else sys.stdout)
    return int(new != old)


def cmd_demo(a: argparse.Namespace) -> int:
    if not a.replay:
        print("only replay mode is provided: run `durable-agent-run demo --replay`", file=sys.stderr)
        return 2
    from .demo import run_demo

    return run_demo(a.pace, Path(a.results) if a.results else None)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="durable-agent-run", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write the seeded task sets (with their replay tapes)")
    g.add_argument("--set", choices=("dev", "eval", "all"), default="all")
    g.add_argument("--out", default="data")
    g.set_defaults(fn=cmd_generate)

    c = sub.add_parser("chaos", help="run tasks in worker processes and SIGKILL them")
    c.add_argument("--set", choices=("dev", "eval"), default="eval")
    c.add_argument("--data", default="data")
    c.add_argument("--impls", default="journal,naive,restart-keyed", help="comma list of journal, naive, restart-keyed, temporal")
    c.add_argument("--modes", default="site", help="comma list of site, timed (a no-kill run is always included)")
    c.add_argument("--focus", choices=("all", "inflight"), default="all")
    c.add_argument("--legacy", default="", help="tools whose service ignores idempotency keys, e.g. send_message")
    c.add_argument("--model", default="replay", help="replay, ollama:<name> or anthropic:<id>")
    c.add_argument("--runs", type=int, default=0, help="only the first N tasks (0 = all)")
    c.add_argument("--seed", type=int, default=2026)
    c.add_argument("--jobs", type=int, default=8)
    c.add_argument("--latency-ms", type=float, default=8.0)
    c.add_argument("--chunk-ms", type=float, default=3.0)
    c.add_argument("--workdir", default=".dar_work")
    c.add_argument("--temporal-bin", default="", help="path to a Temporal CLI binary; else the SDK downloads one")
    c.add_argument("--out", required=True)
    c.set_defaults(fn=cmd_chaos)

    r = sub.add_parser("report", help="print a table for a results file")
    r.add_argument("results")
    r.add_argument("--kind", choices=sorted(KINDS), default="site")
    r.set_defaults(fn=cmd_report)

    m = sub.add_parser("readme", help="check, or with --write rewrite, the tables in a README from its results files")
    m.add_argument("path", nargs="?", default="README.md")
    m.add_argument("--write", action="store_true")
    m.set_defaults(fn=cmd_readme)

    d = sub.add_parser("demo", help="a short narrated run for a screen recording")
    d.add_argument("--replay", action="store_true", help="use recorded model outputs (the only mode provided)")
    d.add_argument("--pace", type=float, default=1.2, help="seconds between lines")
    d.add_argument("--results", default="results/replay_site.json")
    d.set_defaults(fn=cmd_demo)
    return ap


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.fn(args))


if __name__ == "__main__":
    sys.exit(main())
