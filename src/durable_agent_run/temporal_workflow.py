"""Implementation 2, the workflow side: the same agent loop as a Temporal workflow.

This module is loaded inside the workflow sandbox, so it imports only the pure
`agent` and `tools` modules. Model and tool calls are activities (`temporal_impl.py`).
The workflow holds no side effect itself; replaying its history decides nothing new.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from .agent import run_agent
    from .tools import TOOLS, validate_args

# Retry quickly and for a long time: the only failure worth waiting out here is a dead worker.
RETRY = RetryPolicy(initial_interval=timedelta(milliseconds=100), backoff_coefficient=1.0, maximum_interval=timedelta(milliseconds=100), maximum_attempts=40)
# An activity that stops heartbeating for this long is declared lost and retried on another worker.
HEARTBEAT = timedelta(seconds=2)
LIMIT = timedelta(seconds=60)


class _Context:
    def __init__(self, owner: "AgentRun", spec: Dict[str, Any]) -> None:
        self.owner, self.run_id, self.approval_timeout_s, self.next_op = owner, spec["run_id"], spec["approval_timeout_s"], 0

    def _op(self) -> int:
        op, self.next_op = self.next_op, self.next_op + 1
        return op

    async def model(self, messages: List[Dict[str, str]]) -> Any:
        op = self._op()
        reply = await workflow.execute_activity("model_call", args=[self.run_id, op, messages], start_to_close_timeout=LIMIT, heartbeat_timeout=HEARTBEAT, retry_policy=RETRY)
        return SimpleNamespace(**reply)

    async def tool(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        op = self._op()
        problem = validate_args(name, args)
        if problem is None and TOOLS[name].needs_approval:
            refused = await self._approval(op, args)
            problem = f"approval {refused}" if refused else None
        if problem is not None:
            return {"ok": False, "error": problem}
        result: Dict[str, Any] = await workflow.execute_activity(
            "tool_call", args=[self.run_id, op, name, args], start_to_close_timeout=LIMIT, heartbeat_timeout=HEARTBEAT, retry_policy=RETRY
        )
        return result

    async def _approval(self, op: int, args: Dict[str, Any]) -> Optional[str]:
        request = {k: args.get(k) for k in ("order_id", "amount_cents", "reason")}
        await workflow.execute_activity("request_approval", args=[self.run_id, op, request], start_to_close_timeout=LIMIT, heartbeat_timeout=HEARTBEAT, retry_policy=RETRY)
        try:  # a durable wait: a timer on the server and a signal, with no worker needed in between
            await workflow.wait_condition(lambda: self.owner.decision is not None, timeout=timedelta(seconds=self.approval_timeout_s))
        except asyncio.TimeoutError:
            return "expired"
        return None if self.owner.decision == "approved" else self.owner.decision


@workflow.defn(name="AgentRun")
class AgentRun:
    def __init__(self) -> None:
        self.decision: Optional[str] = None

    @workflow.signal
    def decide(self, decision: str) -> None:
        self.decision = decision

    @workflow.run
    async def run(self, spec: Dict[str, Any]) -> str:
        return await run_agent(_Context(self, spec), spec["task"])
