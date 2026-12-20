"""Implementation 2 on the open-source Temporal development server.

Skipped unless the `temporalio` package is installed and DURABLE_AGENT_RUN_TEMPORAL_BIN names a
Temporal CLI binary (its `server start-dev` is the development server). No account, no network.
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import io
import json
import os

import pytest

pytest.importorskip("temporalio")
BIN = os.environ.get("DURABLE_AGENT_RUN_TEMPORAL_BIN", "")
pytestmark = pytest.mark.skipif(not BIN, reason="set DURABLE_AGENT_RUN_TEMPORAL_BIN to a Temporal CLI binary")

from temporalio.client import Client  # noqa: E402
from temporalio.testing import WorkflowEnvironment  # noqa: E402
from temporalio.worker import Worker  # noqa: E402

from durable_agent_run.harness import Opts  # noqa: E402
from durable_agent_run.models import Chunk  # noqa: E402
from durable_agent_run.probe import Probe  # noqa: E402
from durable_agent_run.temporal_impl import Activities, temporal_experiment  # noqa: E402
from durable_agent_run.temporal_workflow import AgentRun  # noqa: E402
from durable_agent_run.world import World  # noqa: E402


def test_killed_workers_leave_every_effect_applied_once(tmp_path, dev_records):
    base = Opts(workdir=tmp_path, seed=3, jobs=5, latency_ms=2, chunk_ms=1, temporal_bin=BIN, focus="inflight")
    out = asyncio.run(temporal_experiment(dev_records, base, ["site"]))["impls"]["temporal"]
    for mode in ("none", "site"):
        s = out[mode]["summary"]
        assert s["finished"] == s["correct"] == 5 and s["duplicate_effects"] == 0, (mode, s)
    assert out["site"]["summary"]["kills_fired"] >= 3
    refund = next(r for r in out["site"]["runs"] if r["type"] == "refund_with_approval")
    assert refund["parks"] == 1  # the workflow waited for the approval with no worker running


FAKE = [
    json.dumps({"tool": "issue_refund", "args": {"order_id": "O-1", "amount_cents": 100, "reason": "r"}}),
    json.dumps({"final": "gave up"}),
]


class FakeModel:
    name = "fake"

    def stream(self, messages):
        yield Chunk(FAKE[sum(1 for m in messages if m["role"] == "assistant")], 5, 5)


def test_an_unanswered_approval_expires_on_a_server_side_timer(tmp_path):
    async def go():
        env = await WorkflowEnvironment.start_local(dev_server_existing_path=BIN, dev_server_startup_timeout=timedelta(seconds=60))
        try:
            world = World(tmp_path)
            world.add_order({"order_id": "O-1", "customer": "cust-01", "total_cents": 5000, "status": "paid"})
            acts = Activities(world, FakeModel(), Probe(out=io.StringIO()))
            client = await Client.connect(env.client.service_client.config.target_host)
            async with Worker(
                client,
                task_queue="q",
                workflows=[AgentRun],
                activities=[acts.model_call, acts.tool_call, acts.request_approval],
                activity_executor=ThreadPoolExecutor(2),
            ):
                spec = {"run_id": "w1", "task": {"instruction": "refund"}, "approval_timeout_s": 1}
                final = await client.execute_workflow("AgentRun", spec, id="w1", task_queue="q", execution_timeout=timedelta(seconds=60))
            return final, [r[1] for r in world.effect_rows()]
        finally:
            await env.shutdown()

    final, kinds = asyncio.run(go())
    assert final == "gave up" and kinds == ["request"]  # asked once, never refunded
