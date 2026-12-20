"""Implementation 1: a durable run on a plain SQLite journal. One writer, no dependency.

The idea in four rules.

1. Every step has a number: the order in which the agent asks for a model reply or
   a tool result. The same code and the same recorded replies give the same numbers.
2. Before a step runs, a `started` row is committed. After it runs, a `completed`
   row is committed with the result. A row is never rewritten.
3. On restart the agent runs again from the top. A step with a `completed` row
   returns that result without calling anything. A step with only a `started` row
   was in flight at the crash: it is called again.
4. A tool call carries a key derived from (run, step). The same key goes out on
   every attempt, so a service that honours keys applies the effect once, whether
   the crash fell before it, during it, or after it and before `completed`.

An approval is a step that waits. The run commits `parked` and the process exits;
no process is needed while a person decides. A later start finds the decision.
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional

from .models import ModelReply, messages_hash, stream_reply
from .probe import Probe
from .tools import TOOLS, validate_args
from .world import ApprovalMismatch, World, idempotency_key

APPROVAL_TTL_S = 24 * 3600  # simulated seconds a person has to decide

SCHEMA = """
CREATE TABLE IF NOT EXISTS journal(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, op INTEGER NOT NULL, type TEXT NOT NULL,
  at REAL NOT NULL, data TEXT NOT NULL, UNIQUE(run_id, op, type));
"""


class Parked(Exception):
    """The run is waiting for a person. The process should exit; a later start resumes."""

    def __init__(self, op: int) -> None:
        super().__init__(f"waiting for approval at step {op}")
        self.op = op


class NonDeterminismError(RuntimeError):
    """On replay, the agent asked for something different from what the journal recorded at that step."""


class Journal:
    def __init__(self, path: Path, run_id: str, world: World) -> None:
        self.run_id, self.world = run_id, world
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)
        self.ops: Dict[int, Dict[str, Any]] = {}
        for op, type_, data in self.db.execute("SELECT op, type, data FROM journal WHERE run_id=? ORDER BY seq", (run_id,)):
            self.ops.setdefault(op, {})[type_] = json.loads(data)

    def record(self, op: int, type_: str, data: Dict[str, Any]) -> None:
        self.db.execute(
            "INSERT INTO journal(run_id, op, type, at, data) VALUES (?,?,?,?,?)",
            (self.run_id, op, type_, self.world.sim_now(), json.dumps(data, sort_keys=True)),
        )
        self.ops.setdefault(op, {})[type_] = data  # memory follows the commit, never leads it


class JournalContext:
    """The agent's view of the world when every step goes through the journal."""

    def __init__(self, run_id: str, journal: Journal, world: World, model: Any, probe: Probe) -> None:
        self.run_id, self.journal, self.world, self.model_impl, self.probe = run_id, journal, world, model, probe
        self.next_op = 0
        done = [op for op, r in journal.ops.items() if "completed" in r and op >= 0]
        flying = [op for op, r in journal.ops.items() if "started" in r and "completed" not in r]
        probe.emit("resume", journal_ops=len(done), in_flight=flying)

    def _begin(self) -> int:
        op, self.next_op = self.next_op, self.next_op + 1
        self.probe.begin_op(op)
        return op

    async def model(self, messages: List[Dict[str, str]]) -> ModelReply:
        op = self._begin()
        rec = self.journal.ops.setdefault(op, {})
        digest = messages_hash(messages)
        if "started" in rec and rec["started"]["input_hash"] != digest:
            raise NonDeterminismError(f"step {op}: the model input differs from the journaled call")
        if "completed" in rec:
            self.probe.emit("op_replay", op=op, kind="model")
            return ModelReply(**rec["completed"])
        self.probe.emit("op_begin", op=op, kind="model", name="model")
        if "started" not in rec:
            self.journal.record(op, "started", {"kind": "model", "input_hash": digest})
        self.probe.hit("model.before_call")
        reply = stream_reply(self.model_impl, messages, self.probe, op)
        self.probe.hit("model.stream_done")
        self.journal.record(op, "completed", {"text": reply.text, "input_tokens": reply.input_tokens, "output_tokens": reply.output_tokens})
        self.probe.emit("op_end", op=op)
        self.probe.hit("journal.completed")
        return reply

    async def tool(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        op = self._begin()
        rec = self.journal.ops.setdefault(op, {})
        if "started" in rec and (rec["started"]["name"], rec["started"]["args"]) != (name, args):
            raise NonDeterminismError(f"step {op}: the tool call differs from the journaled call")
        if "completed" in rec:
            self.probe.emit("op_replay", op=op, kind="tool")
            replayed: Dict[str, Any] = rec["completed"]["result"]
            return replayed
        self.probe.emit("op_begin", op=op, kind="tool", name=name)
        key = idempotency_key(self.run_id, op)
        problem = validate_args(name, args)
        if problem is None and TOOLS[name].needs_approval:
            refused = self._approval(op, key, name, args)
            problem = f"approval {refused}" if refused else None
        if problem is not None:
            result: Dict[str, Any] = {"ok": False, "error": problem}  # never reaches a service
        else:
            if "started" not in rec:
                self.journal.record(op, "started", {"name": name, "args": args, "key": key})  # intent, before the call
            self.probe.hit("tool.intent_journaled")
            result = self.world.call(name, args, key)  # may run twice; the key makes that harmless
            self.probe.hit("tool.response_received")
        self.journal.record(op, "completed", {"result": result})
        self.probe.emit("op_end", op=op)
        self.probe.hit("journal.completed")
        return result

    def _approval(self, op: int, key: str, name: str, args: Dict[str, Any]) -> Optional[str]:
        """None when approved; otherwise why not. Raises Parked while a person has yet to decide."""
        rec = self.journal.ops[op]
        if "approval_resolved" in rec:
            decision = rec["approval_resolved"]["decision"]
            return None if decision == "approved" else decision
        if "approval_requested" not in rec:
            self.journal.record(op, "approval_requested", {"deadline": self.world.sim_now() + APPROVAL_TTL_S})
            self.probe.hit("approval.request_journaled")
        request = {k: args.get(k) for k in ("order_id", "amount_cents", "reason")}
        try:
            self.world.request_approval(key, op, request, tool=name)  # idempotent on the key and bound to this request
        except ApprovalMismatch:
            self.journal.record(op, "approval_resolved", {"decision": "mismatch"})
            return "mismatch"
        self.probe.hit("approval.row_created")
        status = self.world.approval_status(key)
        if status == "pending":
            if self.world.sim_now() < rec["approval_requested"]["deadline"]:
                if "parked" not in rec:
                    self.journal.record(op, "parked", {})
                raise Parked(op)
            status = "expired"
        elif self.world.approval_decided_at(key) > rec["approval_requested"]["deadline"]:
            status = "expired"  # a decision that came after the deadline does not count
        self.probe.hit("approval.decision_read")
        self.journal.record(op, "approval_resolved", {"decision": status})
        return None if status == "approved" else status
