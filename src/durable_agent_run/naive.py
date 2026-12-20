"""The baselines: no journal. After a crash the run starts again from the beginning.

`keyed=False` is the plain version: every tool call carries a fresh random key, so
a service has nothing to recognise a repeat by. `keyed=True` derives the key from
(run, step) as the journal does, to show what the key alone buys and what only the
journal adds (no repeated model calls, and a replayed path that cannot drift).
An approval is waited for inside the process: the process stays up and polls.
"""

from __future__ import annotations

import time
from typing import Any, Dict, List
import uuid

from .models import ModelReply, stream_reply
from .probe import Probe
from .tools import TOOLS, validate_args
from .world import ApprovalMismatch, World, idempotency_key


class DirectContext:
    def __init__(self, run_id: str, world: World, model: Any, probe: Probe, keyed: bool) -> None:
        self.run_id, self.world, self.model_impl, self.probe, self.keyed = run_id, world, model, probe, keyed
        self.next_op = 0

    def _begin(self) -> int:
        op, self.next_op = self.next_op, self.next_op + 1
        self.probe.begin_op(op)
        return op

    def _key(self, op: int) -> str:
        return idempotency_key(self.run_id, op) if self.keyed else uuid.uuid4().hex

    async def model(self, messages: List[Dict[str, str]]) -> ModelReply:
        op = self._begin()
        self.probe.emit("op_begin", op=op, kind="model", name="model")
        self.probe.hit("model.before_call")
        reply = stream_reply(self.model_impl, messages, self.probe, op)
        self.probe.hit("model.stream_done")
        self.probe.emit("op_end", op=op)
        self.probe.hit("journal.completed")
        return reply

    async def tool(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        op = self._begin()
        self.probe.emit("op_begin", op=op, kind="tool", name=name)
        problem = validate_args(name, args)
        if problem is None and TOOLS[name].needs_approval:
            refused = self._wait_for_approval(op, args)
            problem = f"approval {refused}" if refused else None
        if problem is not None:
            result: Dict[str, Any] = {"ok": False, "error": problem}
        else:
            self.probe.hit("tool.intent_journaled")  # the moment just before the request; nothing is written
            result = self.world.call(name, args, self._key(op))
            self.probe.hit("tool.response_received")
        self.probe.emit("op_end", op=op)
        self.probe.hit("journal.completed")
        return result

    def _wait_for_approval(self, op: int, args: Dict[str, Any]) -> str:
        key = self._key(op)
        self.probe.hit("approval.request_journaled")
        try:
            self.world.request_approval(key, op, {k: args.get(k) for k in ("order_id", "amount_cents", "reason")})
        except ApprovalMismatch:
            return "mismatch"  # an approval under this key belongs to a different request
        self.probe.hit("approval.row_created")
        self.probe.emit("approval_wait", op=op)
        while self.world.approval_status(key) == "pending":
            time.sleep(0.02)
        self.probe.hit("approval.decision_read")
        status = self.world.approval_status(key)
        return "" if status == "approved" else status
