"""The worker's line to its supervisor: events out, kill sites in.

A worker prints one JSON object per line on stdout. Most lines are progress
(`op_begin`, `op_end`, `tokens`). A line `hit` names a *site*: a position in the
life of a step, such as "the service applied the effect and the reply has not
come back". When the supervisor has armed a site, the worker announces `stall`
and then waits there. The supervisor reads `stall` and sends SIGKILL to the
process. The worker never raises, never exits and never learns that it is being
killed; the stall only makes the kill position exact. A second mode kills at a
random wall-clock time with no stall at all (see `harness.py`).
"""

from __future__ import annotations

import json
import sys
import time
from typing import Any, Dict, Optional

# The positions in the life of one step, in the order they happen.
MODEL_SITES = ("model.before_call", "model.chunk", "model.stream_done", "journal.completed")
TOOL_SITES = (
    "tool.intent_journaled",
    "service.before_apply",
    "service.after_apply",
    "tool.response_received",
    "journal.completed",
)
APPROVAL_SITES = ("approval.request_journaled", "approval.row_created", "approval.decision_read")


class NullOut:
    """A sink for a probe nobody is listening to."""

    def write(self, _: str) -> int:
        return 0

    def flush(self) -> None:
        return None


class Probe:
    """Event writer and kill-site announcer for one worker process."""

    def __init__(self, arm: Optional[Dict[str, Any]] = None, out: Optional[Any] = None) -> None:
        self.arm = arm
        self.out = out if out is not None else sys.stdout
        self.op = -1
        self.fired = False

    def emit(self, ev: str, **fields: Any) -> None:
        self.out.write(json.dumps({"ev": ev, **fields}, separators=(",", ":")) + "\n")
        self.out.flush()

    def begin_op(self, op: int) -> None:
        self.op = op

    def hit(self, site: str, chunk: Optional[int] = None) -> None:
        self.emit("hit", site=site, op=self.op, chunk=chunk)
        arm = self.arm
        if arm is None or self.fired or arm["op"] != self.op:
            return
        here = arm["site"] == site and arm.get("chunk") in (None, chunk)
        # A live model can end its stream before the armed chunk: the kill then lands as the stream ends.
        overflow = site == "model.stream_done" and arm["site"] == "model.chunk"
        if here or overflow:
            self.fired = True
            self.emit("stall", site=site, op=self.op, chunk=chunk, planned=arm["site"])
            while True:  # wait here to be killed
                time.sleep(3600)
