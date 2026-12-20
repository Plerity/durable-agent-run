"""Implementation 2: the same agent on Temporal, against the open-source development server.

Needs `pip install durable-agent-run[temporal]` (temporalio). Nothing here talks to
Temporal Cloud or any account. This module holds the activities, the worker process
(`python -m durable_agent_run.temporal_impl`), and the supervisor that starts a
workflow, kills and restarts its worker, and signals the approval.
"""

from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import json
from pathlib import Path
import shutil
import signal
import sys
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from temporalio import activity
from temporalio.client import Client
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from . import harness
from .harness import Incarnation, Opts, finalize, send_signal
from .models import stream_reply
from .probe import Probe
from .temporal_workflow import AgentRun
from .tools import TOOLS
from .world import World, idempotency_key
from .worker import make_model

APPROVAL_TIMEOUT_S = 24 * 3600


class Activities:
    """Model and tool calls. Each carries the same probe sites as the journal implementation."""

    def __init__(self, world: World, model: Any, probe: Probe) -> None:
        self.world, self.model, self.probe = world, model, probe

    @activity.defn(name="model_call")
    def model_call(self, run_id: str, op: int, messages: List[Dict[str, str]]) -> Dict[str, Any]:
        p = self.probe
        p.begin_op(op)
        activity.heartbeat()
        p.emit("op_begin", op=op, kind="model", name="model")
        p.hit("model.before_call")
        reply = stream_reply(self.model, messages, p, op, on_chunk=activity.heartbeat)
        p.hit("model.stream_done")
        p.emit("op_end", op=op)
        return {"text": reply.text, "input_tokens": reply.input_tokens, "output_tokens": reply.output_tokens}

    @activity.defn(name="tool_call")
    def tool_call(self, run_id: str, op: int, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        p = self.probe
        p.begin_op(op)
        activity.heartbeat()
        p.emit("op_begin", op=op, kind="tool", name=name)
        p.hit("tool.intent_journaled")  # the schedule event is already in the workflow history
        result = self.world.call(name, args, idempotency_key(run_id, op))
        activity.heartbeat()
        p.hit("tool.response_received")
        p.emit("op_end", op=op)
        return result

    @activity.defn(name="request_approval")
    def request_approval(self, run_id: str, op: int, request: Dict[str, Any]) -> None:
        p = self.probe
        p.begin_op(op)
        activity.heartbeat()
        p.emit("op_begin", op=op, kind="tool", name="approval")
        p.hit("approval.request_journaled")
        self.world.request_approval(idempotency_key(run_id, op), op, request)
        p.hit("approval.row_created")
        p.emit("approval_requested", op=op)


async def serve(args: argparse.Namespace) -> None:
    rec = json.loads(Path(args.task_file).read_text())
    probe = Probe(json.loads(args.arm) if args.arm else None)
    world = World(Path(args.dir), probe=probe, latency_s=args.latency_ms / 1000, legacy_tools=[t for t in args.legacy.split(",") if t])
    world.add_order(rec["task"]["order"])
    model = make_model(args.model, rec["tape"], args.chunk_ms / 1000, None)
    acts = Activities(world, model, probe)
    client = await Client.connect(args.address)
    worker = Worker(
        client,
        task_queue=args.queue,
        workflows=[AgentRun],
        activities=[acts.model_call, acts.tool_call, acts.request_approval],
        activity_executor=ThreadPoolExecutor(2),
        max_concurrent_activities=1,
        sticky_queue_schedule_to_start_timeout=timedelta(seconds=1),  # a dead worker's cached workflow is dropped after 1 s, not 10
    )
    await worker.run()


def worker_main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="durable_agent_run.temporal_impl")
    for flag in ("--address", "--queue", "--dir", "--task-file"):
        ap.add_argument(flag, required=True)
    ap.add_argument("--arm", default="")
    ap.add_argument("--latency-ms", type=float, default=0.0)
    ap.add_argument("--chunk-ms", type=float, default=0.0)
    ap.add_argument("--legacy", default="")
    ap.add_argument("--model", default="replay")
    asyncio.run(serve(ap.parse_args(argv)))
    return 0


# ---- the supervisor --------------------------------------------------------------------------

_clients: Dict[str, Client] = {}


async def _client(address: str) -> Client:
    if address not in _clients:
        _clients[address] = await Client.connect(address)
    return _clients[address]


async def _incarnation(cmd: List[str], run_dir: Path, kill_after_s: Optional[float], result: "asyncio.Future[Any]") -> Tuple[Incarnation, bool]:
    """One worker process. Ends when it is killed (planned), parked (approval), or the workflow has finished."""
    err = open(run_dir / "stderr.log", "ab")
    t0 = time.monotonic()
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=err)
    events: List[Dict[str, Any]] = []
    killed: Dict[str, Any] = {}
    park = asyncio.Event()

    async def pump() -> None:
        assert proc.stdout is not None
        async for line in proc.stdout:
            if not line.startswith(b"{"):
                continue
            ev = json.loads(line)
            ev["t"] = time.monotonic()
            events.append(ev)
            if ev["ev"] == "stall":
                send_signal(proc, signal.SIGKILL)
                killed.update({"timed": False, "site": ev["planned"], "fired_at": ev["site"], "op": ev["op"], "chunk": ev.get("chunk")})
            elif ev["ev"] == "approval_requested":
                park.set()

    async def kill_later() -> None:
        await asyncio.sleep(kill_after_s or 0)
        if proc.returncode is None:
            last = next((e for e in reversed(events) if e["ev"] == "hit"), None)
            if not send_signal(proc, signal.SIGKILL):
                return  # nothing was killed
            killed.update({"timed": True, "site": last["site"] if last else "boot", "op": last["op"] if last else None})

    try:
        pump_t = asyncio.ensure_future(pump())
        park_t = asyncio.ensure_future(park.wait())
        timer = asyncio.ensure_future(kill_later()) if kill_after_s is not None else None
        await asyncio.wait({pump_t, park_t, result}, return_when=asyncio.FIRST_COMPLETED)
        parked = False
        if not pump_t.done():
            if park.is_set() and not result.done():
                await asyncio.sleep(0.5)  # let the activity's completion reach the server, then stop the worker for good
                parked = True
            send_signal(proc, signal.SIGTERM)  # not a chaos kill: the run is parked, or finished
        await pump_t
        rc = await proc.wait()
        for t in (park_t, timer):
            if t is not None:
                t.cancel()
        err.close()
        return Incarnation(events, rc, killed or None, t0, time.monotonic()), parked
    except BaseException:
        send_signal(proc, signal.SIGKILL)  # an interrupted experiment must not leave a worker running
        raise


async def supervise_temporal(opts: Opts, rec: Dict[str, Any], run_dir: Path, plan: Optional[List[Any]], hours: int) -> Dict[str, Any]:
    task = rec["task"]
    if run_dir.exists():
        shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)
    task_file = run_dir / "task.json"
    task_file.write_text(json.dumps(rec))
    wid = f"{run_dir.parent.name}-{task['task_id']}"
    client = await _client(opts.address)
    handle = await client.start_workflow(
        "AgentRun", {"run_id": wid, "task": task, "approval_timeout_s": APPROVAL_TIMEOUT_S}, id=wid, task_queue=wid, execution_timeout=timedelta(minutes=10)
    )
    result = asyncio.ensure_future(handle.result())
    incs: List[Incarnation] = []
    kills: List[Dict[str, Any]] = []
    parks = 0
    t0 = time.monotonic()
    for _ in range(harness.MAX_INCARNATIONS):
        k = len(kills)
        arm = plan[k] if (opts.mode == "site" and plan and k < len(plan)) else None
        delay = plan[k] if (opts.mode == "timed" and plan and k < len(plan)) else None
        cmd = [
            sys.executable, "-m", "durable_agent_run.temporal_impl", "--address", opts.address, "--queue", wid, "--dir", str(run_dir),
            "--task-file", str(task_file), "--latency-ms", str(opts.latency_ms), "--chunk-ms", str(opts.chunk_ms),
            "--legacy", ",".join(opts.legacy), "--model", opts.model,
        ]  # fmt: skip
        if arm:
            cmd += ["--arm", json.dumps(arm)]
        inc, parked = await _incarnation(cmd, run_dir, delay, result)
        incs.append(inc)
        if inc.killed:
            kills.append(inc.killed)
        if parked:
            parks += 1
            try:
                await handle.signal("decide", "approved")  # a person decides while no worker is running
            except RPCError:
                pass  # a second park event after the decision was already delivered, and the workflow has finished
        if result.done():
            break
        if not (inc.killed or parked):
            break  # the worker died on its own: stderr.log has the traceback
    finished = False
    if not result.done():
        try:
            await asyncio.wait_for(asyncio.shield(result), timeout=60)
        except Exception:  # an unfinished or failed run is reported as such, not raised
            pass
    if result.done() and not result.cancelled() and result.exception() is None:
        finished = True
        (run_dir / "result.json").write_text(json.dumps({"final": result.result()}))
    elif not result.done():
        result.cancel()
    return finalize(opts, task, run_dir, incs, kills, parks, finished, time.monotonic() - t0, plan, hours)


async def temporal_experiment(records: Sequence[Dict[str, Any]], base: Opts, modes: Sequence[str]) -> Dict[str, Any]:
    """Start the development server on a free port, run the experiment against it, stop it."""
    env = await WorkflowEnvironment.start_local(
        dev_server_existing_path=base.temporal_bin or None,
        download_dest_dir=str(base.workdir / "temporal-bin") if not base.temporal_bin else None,
        dev_server_startup_timeout=timedelta(seconds=60),
    )
    try:
        base.address = env.client.service_client.config.target_host
        out = await harness.experiment(records, base, ["temporal"], modes, runners={"temporal": supervise_temporal})
    finally:
        await env.shutdown()
    _clients.clear()
    return out


if __name__ == "__main__":
    sys.exit(worker_main())
