"""The chaos harness: run an agent in a real worker process and SIGKILL it from outside.

A run goes through one or more *incarnations*. The supervisor starts a worker
process, reads its event lines, and kills it with SIGKILL at a planned point:

* `site` mode: the plan names a step and a position inside it (see `probe.py`);
  the worker stalls there and the supervisor kills it.
* `timed` mode: the plan names a fraction of the reference run time; the supervisor
  kills the process that long after it started, wherever it happens to be.

Then it starts a fresh process for the same run. Up to three kills per run. When a
worker parks for an approval the supervisor plays the approver: it advances the
simulated clock by some hours and approves.

The plan is drawn from `random.Random(f"{seed}:{run_id}:{family}")` and written to
the results, so a run can be repeated from its plan.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import random
import shutil
import signal
import statistics
import sys
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple

from .probe import APPROVAL_SITES, MODEL_SITES, TOOL_SITES
from .tasks import oracle_rows
from .tools import TOOLS
from .world import World, letters

EXIT_PARKED = 75
INFLIGHT_SITES = ("tool.intent_journaled", "service.before_apply", "service.after_apply", "tool.response_received")
MAX_INCARNATIONS = 12


@dataclass
class Opts:
    impl: str = "journal"  # journal, naive, restart-keyed
    mode: str = "site"  # none, site, timed
    seed: int = 2026
    legacy: Tuple[str, ...] = ()
    latency_ms: float = 8.0
    chunk_ms: float = 3.0
    model: str = "replay"
    workdir: Path = field(default_factory=lambda: Path(".dar_work"))
    jobs: int = 8
    oracle: bool = False  # judge by key fields against the task oracle (live runs) instead of a reference digest
    record_tapes: bool = False
    focus: str = "all"  # all: every site; inflight: only the sites inside an effectful tool call
    address: str = ""  # Temporal frontend, for impl temporal
    temporal_bin: str = ""


# ---- the plan -------------------------------------------------------------------------------


def sites_for(op: Dict[str, Any], family: str) -> List[str]:
    """Kill sites that exist for a step. The Temporal family has no journal rows to stall after."""
    journal = family != "temporal"
    if op["kind"] == "model":
        sites = [s for s in MODEL_SITES if journal or s != "journal.completed"]
    else:
        sites = [s for s in TOOL_SITES if journal or s != "journal.completed"]
        spec = TOOLS.get(op["name"])
        if spec is not None and spec.needs_approval:
            sites = [s for s in APPROVAL_SITES if journal or s != "approval.decision_read"] + sites
    return sites


def plan_rank(kill: Dict[str, Any], ops: Sequence[Dict[str, Any]], family: str) -> Tuple[int, int, int]:
    return (kill["op"], sites_for(ops[kill["op"]], family).index(kill["site"]), kill.get("chunk") or 0)


def plan_kills(seed: int, run_id: str, ops: Sequence[Dict[str, Any]], family: str, focus: str = "all") -> List[Dict[str, Any]]:
    """1 to 3 distinct kill points: a step chosen uniformly, then a position within the step uniformly.

    focus="inflight" keeps only steps that change the world and only the positions inside the call itself."""
    rng = random.Random(f"{seed}:{run_id}:{family}")
    want = rng.randint(1, 3)
    kills: Dict[Tuple[int, int, int], Dict[str, Any]] = {}
    pool = [i for i, o in enumerate(ops) if focus == "all" or (o["kind"] == "tool" and o["name"] in TOOLS and TOOLS[o["name"]].effect)]
    while len(kills) < want:
        op = rng.choice(pool)
        choices = sites_for(ops[op], family)
        if focus == "inflight":
            choices = [c for c in choices if c in INFLIGHT_SITES]
        site = rng.choice(choices)
        kill: Dict[str, Any] = {"op": op, "site": site}
        if site == "model.chunk":
            kill["chunk"] = rng.randrange(1, max(2, ops[op].get("chunks", 6)))
        kills[plan_rank(kill, ops, family)] = kill
    return [kills[k] for k in sorted(kills)]


def plan_delays(seed: int, run_id: str, family: str) -> List[float]:
    rng = random.Random(f"{seed}:{run_id}:{family}:timed")
    return [rng.random() for _ in range(rng.randint(1, 3))]


# ---- one worker process ---------------------------------------------------------------------


@dataclass
class Incarnation:
    events: List[Dict[str, Any]]
    returncode: int
    killed: Optional[Dict[str, Any]]
    t_spawn: float
    t_end: float


def send_signal(proc: Any, sig: int) -> bool:
    """Signal a process by pid. `Process.kill()` polls the child first and can reap it, so the exit code comes back wrong."""
    try:
        os.kill(proc.pid, sig)
    except ProcessLookupError:
        return False  # it exited in the meantime
    return True


def approve_now(run_dir: Path, hours: int, approve: bool = True) -> int:
    """The person acts: hours pass, then every pending request is decided."""
    world = World(run_dir)
    world.advance(hours * 3600)
    n = world.decide_pending(approve)
    world.close()
    return n


async def run_process(cmd: List[str], run_dir: Path, kill_after_s: Optional[float], hours: int, on_event: Optional[Callable[[Dict[str, Any], int], None]] = None) -> Incarnation:  # fmt: skip
    """Start one worker, read its events, and SIGKILL it when the plan says to."""
    err = open(run_dir / "stderr.log", "ab")
    t0 = time.monotonic()
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=err)
    events: List[Dict[str, Any]] = []
    killed: Dict[str, Any] = {}

    async def kill_later() -> None:
        await asyncio.sleep(kill_after_s or 0)
        if proc.returncode is None:
            last = next((e for e in reversed(events) if e["ev"] == "hit"), None)
            if not send_signal(proc, signal.SIGKILL):
                return  # nothing was killed
            killed.update({"timed": True, "site": last["site"] if last else "boot", "op": last["op"] if last else None})

    timer = asyncio.create_task(kill_later()) if kill_after_s is not None else None
    assert proc.stdout is not None
    try:
        await _read(proc, events, killed, on_event, run_dir, hours)
    except BaseException:
        send_signal(proc, signal.SIGKILL)  # an interrupted experiment must not leave a worker running
        raise
    rc = await proc.wait()
    if timer is not None:
        timer.cancel()
    err.close()
    return Incarnation(events, rc, killed or None, t0, time.monotonic())


async def _read(proc: Any, events: List[Dict[str, Any]], killed: Dict[str, Any], on_event: Optional[Callable[[Dict[str, Any], int], None]], run_dir: Path, hours: int) -> None:  # fmt: skip
    async for line in proc.stdout:
        if not line.startswith(b"{"):
            continue  # a library's own log line, not an event
        ev = json.loads(line)
        ev["t"] = time.monotonic()
        events.append(ev)
        if on_event is not None:
            on_event(ev, proc.pid)
        if ev["ev"] == "stall":
            send_signal(proc, signal.SIGKILL)  # the worker is stalled at the planned site and learns nothing
            killed.update({"timed": False, "site": ev["planned"], "fired_at": ev["site"], "op": ev["op"], "chunk": ev.get("chunk")})
        elif ev["ev"] == "approval_wait":
            approve_now(run_dir, hours)


def worker_cmd(opts: Opts, run_dir: Path, run_id: str, task_file: Path, arm: Optional[Dict[str, Any]]) -> List[str]:
    cmd = [
        sys.executable, "-m", "durable_agent_run.worker", "--impl", opts.impl, "--dir", str(run_dir), "--run-id", run_id,
        "--task-file", str(task_file), "--latency-ms", str(opts.latency_ms), "--chunk-ms", str(opts.chunk_ms),
        "--legacy", ",".join(opts.legacy), "--model", opts.model,
    ]  # fmt: skip
    if arm:
        cmd += ["--arm", json.dumps(arm)]
    if opts.record_tapes:
        cmd += ["--record-tape", str(run_dir / "recorded_tape.jsonl")]
    return cmd


# ---- reading events -------------------------------------------------------------------------


def ops_trace(events: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    ops: Dict[int, Dict[str, Any]] = {}
    for e in events:
        if e["ev"] == "op_begin" and e["op"] not in ops:
            ops[e["op"]] = {"op": e["op"], "kind": e["kind"], "name": e["name"], "chunks": 0}
        elif e["ev"] == "hit" and e["site"] == "model.chunk" and e["op"] in ops:
            ops[e["op"]]["chunks"] = max(ops[e["op"]]["chunks"], e["chunk"])
    return [ops[k] for k in sorted(ops)]


def lost_work(incs: Sequence[Incarnation]) -> Dict[str, int]:
    """Model calls and tokens spent beyond the one successful attempt each step needs."""
    attempts: Dict[int, List[List[int]]] = {}  # op -> [[tokens, completed], ...]
    calls = 0
    for inc in incs:
        for e in inc.events:
            if e["ev"] == "op_begin" and e["kind"] == "model":
                calls += 1
                attempts.setdefault(e["op"], []).append([0, 0])
            elif e["ev"] == "tokens":
                attempts[e["op"]][-1][0] += e["i"] + e["o"]
            elif e["ev"] == "op_end" and e["op"] in attempts:
                attempts[e["op"]][-1][1] = 1
    total = sum(a[0] for lst in attempts.values() for a in lst)
    kept = sum(next((a[0] for a in reversed(lst) if a[1]), 0) for lst in attempts.values())
    needed = sum(1 for lst in attempts.values() if any(a[1] for a in lst))
    return {"model_calls": calls, "extra_model_calls": calls - needed, "tokens_spent": total, "tokens_respent": total - kept}


def resume_latencies(incs: Sequence[Incarnation]) -> List[float]:
    """After each kill: seconds from starting the new process to its first step that was not already finished."""
    out: List[float] = []
    done: Set[int] = set()
    for prev, nxt in zip(incs, incs[1:]):
        done |= {e["op"] for e in prev.events if e["ev"] == "op_end"}
        if prev.killed is None:
            continue
        first = next((e for e in nxt.events if e["ev"] == "op_begin" and e["op"] >= len(done)), None)
        if first is not None:
            out.append(first["t"] - nxt.t_spawn)
    return out


# ---- one run --------------------------------------------------------------------------------


async def supervise(opts: Opts, rec: Dict[str, Any], run_dir: Path, plan: Optional[List[Any]], hours: int) -> Dict[str, Any]:
    task = rec["task"]
    run_id = task["task_id"]
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)
    task_file = run_dir / "task.json"
    task_file.write_text(json.dumps(rec))
    incs: List[Incarnation] = []
    kills_fired: List[Dict[str, Any]] = []
    parks = 0
    t0 = time.monotonic()
    finished = False
    for i in range(MAX_INCARNATIONS):
        k = len(kills_fired)  # the next planned kill; a park or a finish does not use one up
        arm = plan[k] if (opts.mode == "site" and plan and k < len(plan)) else None
        delay = plan[k] if (opts.mode == "timed" and plan and k < len(plan)) else None  # seconds
        inc = await run_process(worker_cmd(opts, run_dir, run_id, task_file, arm), run_dir, delay, hours)
        incs.append(inc)
        if inc.killed:
            kills_fired.append(inc.killed)
        if inc.returncode == 0:
            finished = True
            break
        if inc.returncode == EXIT_PARKED:
            parks += 1
            approve_now(run_dir, hours)
        elif not inc.killed:
            break  # a real failure: stderr.log has the traceback
    return finalize(opts, task, run_dir, incs, kills_fired, parks, finished, time.monotonic() - t0, plan, hours)


def finalize(opts: Opts, task: Dict[str, Any], run_dir: Path, incs: Sequence[Incarnation], kills_fired: List[Dict[str, Any]], parks: int, finished: bool, wall: float, plan: Optional[List[Any]], hours: int) -> Dict[str, Any]:  # fmt: skip
    """Read the finished world and the event streams into one record."""
    world = World(run_dir)
    waits = sum(1 for inc in incs for e in inc.events if e["ev"] == "approval_wait")
    out: Dict[str, Any] = {
        "run_id": task["task_id"], "type": task["type"], "impl": opts.impl, "mode": opts.mode,
        "plan": plan, "kills_fired": kills_fired, "incarnations": len(incs), "parks": parks,
        "finished": finished, "returncodes": [inc.returncode for inc in incs], "wall_s": round(wall, 4),
        "duplicates": world.duplicates(), "dedupe_hits": world.dedupe_hits(), "key_conflicts": world.key_conflicts(), "digest": world.digest(),
        "resume_ms": [round(x * 1000, 1) for x in resume_latencies(incs)],
        "sim_hours_waited": hours if (parks + waits) else 0,
        **lost_work(incs),
    }  # fmt: skip
    if finished:
        out["final"] = json.loads((run_dir / "result.json").read_text())["final"]
    out["ledger"] = ledger_rows(Counter(world.effect_rows()))
    keys = Counter(world.key_rows())
    out["key_rows_match_oracle"] = world.key_rows() == oracle_rows(task, opts.legacy)
    out["oracle_missing"] = sum((Counter(oracle_rows(task, opts.legacy)) - keys).values())
    out["key_duplicates"] = sum(n - 1 for n in keys.values() if n > 1)
    if opts.oracle:  # a live model words a repeated message differently: judge repeats on the fields the task fixes
        out["duplicates"] = out["key_duplicates"]
    out["ops"] = ops_trace([e for inc in incs for e in inc.events])
    world.close()
    return out


def ledger_rows(c: "Counter[Tuple[str, str, str]]") -> List[List[Any]]:
    return [[*row, n] for row, n in sorted(c.items())]


# ---- a whole set ----------------------------------------------------------------------------


Runner = Callable[[Opts, Dict[str, Any], Path, Optional[List[Any]], int], Awaitable[Dict[str, Any]]]


async def run_set(opts: Opts, records: Sequence[Dict[str, Any]], plans: Dict[str, List[Any]], label: str, runner: Runner = supervise) -> Dict[str, Dict[str, Any]]:  # fmt: skip
    sem = asyncio.Semaphore(opts.jobs)
    results: Dict[str, Dict[str, Any]] = {}

    async def one(rec: Dict[str, Any]) -> None:
        async with sem:
            tid = rec["task"]["task_id"]
            hours = random.Random(f"{opts.seed}:{tid}:approver").randint(1, 8)
            run_dir = opts.workdir / label / tid
            results[tid] = await runner(opts, rec, run_dir, plans.get(tid), hours)

    await asyncio.gather(*(one(r) for r in records))
    return results


SLIM_KEYS = (
    "run_id", "type", "plan", "kills_fired", "returncodes", "incarnations", "parks", "finished", "correct", "duplicates", "missing",
    "dedupe_hits", "key_conflicts", "extra_model_calls", "model_calls", "tokens_spent", "tokens_respent", "resume_ms", "wall_s", "final", "predicted_duplicates",
)  # fmt: skip


def slim(run: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: run[k] for k in SLIM_KEYS if k in run}
    out["digest"] = "sha256:" + letters(run["digest"][:16])
    if run["duplicates"] or not run.get("correct"):
        out["ledger"] = run["ledger"]  # keep the evidence for every failure
    return out


async def experiment(records: Sequence[Dict[str, Any]], base: Opts, impls: Sequence[str], modes: Sequence[str], runners: Optional[Dict[str, Runner]] = None) -> Dict[str, Any]:  # fmt: skip
    """The reference (journal, no kills), then each impl with no kills and with kills in each mode."""
    ref_opts = Opts(**{**base.__dict__, "impl": "journal", "mode": "none"})
    ref = await run_set(ref_opts, records, {}, "ref")
    result: Dict[str, Any] = {"reference": {"summary": summarize(list(ref.values())), "wall_s": {t: r["wall_s"] for t, r in ref.items()}}, "impls": {}}
    for r in ref.values():
        judge(r, r, base.oracle)
    result["reference"]["summary"] = summarize(list(ref.values()))
    for impl in impls:
        block: Dict[str, Any] = {}
        for mode in ("none", *modes):
            opts = Opts(**{**base.__dict__, "impl": impl, "mode": mode})
            family = "temporal" if impl == "temporal" else "journal"
            plans: Dict[str, List[Any]] = {}
            for tid, r in ref.items():
                if mode == "site":
                    plans[tid] = plan_kills(base.seed, tid, r["ops"], family, base.focus)
                elif mode == "timed":
                    plans[tid] = [f * r["wall_s"] for f in plan_delays(base.seed, tid, family)]
            runs = await run_set(opts, records, plans, f"{impl}-{mode}", (runners or {}).get(impl, supervise))
            judged = [judge(runs[tid], ref[tid], base.oracle) for tid in sorted(runs)]
            if base.legacy and mode == "site":
                for r in judged:
                    r["predicted_duplicates"] = predicted_duplicates(r, base.legacy) if impl in ("journal", "temporal") else None
            block[mode] = {"summary": summarize(judged), "runs": [slim(r) for r in judged]}
        result["impls"][impl] = block
    return result


LANDED_SITES = ("service.after_apply", "tool.response_received")


def predicted_duplicates(run: Dict[str, Any], legacy: Sequence[str]) -> int:
    """A kill after the effect landed and before the step was recorded makes a key-blind service run it again."""
    names = {o["op"]: o["name"] for o in run["ops"]}
    return sum(1 for k in run["kills_fired"] if not k["timed"] and k["site"] in LANDED_SITES and names.get(k["op"]) in legacy)


def judge(run: Dict[str, Any], ref: Dict[str, Any], oracle: bool) -> Dict[str, Any]:
    """Correct = finished and the final world is the reference world (or, for live runs, matches the task oracle)."""
    ok = bool(run["finished"]) and (run["key_rows_match_oracle"] if oracle else run["digest"] == ref["digest"])
    ref_rows = Counter({tuple(r[:3]): r[3] for r in ref["ledger"]})
    got = Counter({tuple(r[:3]): r[3] for r in run["ledger"]})
    run["correct"] = ok
    run["missing"] = run["oracle_missing"] if oracle else sum((ref_rows - got).values())
    return run


def percentile(values: Sequence[float], q: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    return s[min(len(s) - 1, int(round(q * (len(s) - 1))))]


def summarize(runs: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    lat = [x for r in runs for x in r["resume_ms"]]
    fired = Counter(k["site"] for r in runs for k in r["kills_fired"])
    return {
        "runs": len(runs),
        "finished": sum(1 for r in runs if r["finished"]),
        "correct": sum(1 for r in runs if r.get("correct")),
        "runs_with_duplicates": sum(1 for r in runs if r["duplicates"]),
        "duplicate_effects": sum(r["duplicates"] for r in runs),
        "missing_effects": sum(r.get("missing", 0) for r in runs),
        "kills_fired": sum(len(r["kills_fired"]) for r in runs),
        "kills_by_site": dict(sorted(fired.items())),
        "dedupe_hits": sum(r["dedupe_hits"] for r in runs),
        "key_conflicts": sum(r["key_conflicts"] for r in runs),
        "predicted_duplicates": sum(r["predicted_duplicates"] for r in runs) if any(r.get("predicted_duplicates") is not None for r in runs) else None,
        "runs_matching_prediction": sum(1 for r in runs if r.get("predicted_duplicates") == r["duplicates"]) if any(r.get("predicted_duplicates") is not None for r in runs) else None,
        "extra_model_calls": sum(r["extra_model_calls"] for r in runs),
        "model_calls": sum(r["model_calls"] for r in runs),
        "tokens_spent": sum(r["tokens_spent"] for r in runs),
        "tokens_respent": sum(r["tokens_respent"] for r in runs),
        "resume_ms_median": statistics.median(lat) if lat else None,
        "resume_ms_p95": percentile(lat, 0.95),
        "resume_samples": len(lat),
        "wall_s_median": statistics.median(r["wall_s"] for r in runs) if runs else None,
        "incarnations_mean": round(statistics.mean(r["incarnations"] for r in runs), 3) if runs else None,
    }
