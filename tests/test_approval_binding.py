"""An approval belongs to the request it was asked for. The request row in the ledger and the approval row are written in
one transaction, so no kill and no second writer can leave one without the other."""

import asyncio
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys

import pytest

from durable_agent_run.naive import DirectContext
from durable_agent_run.probe import NullOut, Probe
from durable_agent_run.world import ApprovalMismatch, World, idempotency_key

A = {"order_id": "O-1", "amount_cents": 54965, "reason": "r"}
B = {"order_id": "O-1", "amount_cents": 42290, "reason": "r"}
KEY = idempotency_key("run-1", 3)

KILL_IN_THE_WINDOW = """
import os, signal, sys
from durable_agent_run.world import World

world = World(sys.argv[1])


def trace(sql):
    if sql.startswith("INSERT OR IGNORE INTO approvals"):  # the ledger row is written; the approval row is next
        os.kill(os.getpid(), signal.SIGKILL)


world.db.set_trace_callback(trace)
world.request_approval(sys.argv[2], 3, {"order_id": "O-1", "amount_cents": 54965, "reason": "r"})
"""


def test_a_real_kill_between_the_ledger_row_and_the_approval_row_leaves_neither(tmp_path):
    script = tmp_path / "kill_in_window.py"
    script.write_text(KILL_IN_THE_WINDOW)
    run = subprocess.run([sys.executable, str(script), str(tmp_path), KEY], capture_output=True, text=True)
    assert run.returncode == -signal.SIGKILL, run.stderr
    world = World(tmp_path)
    assert world.effect_rows() == [] and world.approval_status(KEY) == "none"  # one transaction: both rolled back
    # A different request under the same run id now starts clean, and the person decides on that request.
    world.request_approval(KEY, 3, B)
    world.decide_pending(True)
    assert world.approval_status(KEY) == "approved"
    assert [r[2] for r in world.effect_rows()] == ['{"amount_cents":42290,"order_id":"O-1","reason":"r"}']  # only B was ever asked


def test_a_failure_between_the_two_rows_rolls_the_ledger_row_back(tmp_path):
    class Failing(World):
        def _insert_approval(self, key, op, digest):
            raise RuntimeError("died here")

    world = Failing(tmp_path)
    with pytest.raises(RuntimeError):
        world.request_approval(KEY, 3, A)
    assert world.effect_rows() == [] and world.approval_status(KEY) == "none"
    assert not world.db.in_transaction


def test_no_second_writer_can_get_between_the_check_and_the_insert(tmp_path):
    seen = []

    class Watching(World):
        def _insert_approval(self, key, op, digest):
            other = sqlite3.connect(self.dir / "world.db", timeout=0, isolation_level=None)
            try:
                other.execute("BEGIN IMMEDIATE")
                seen.append("second writer got in")
            except sqlite3.OperationalError:
                seen.append("second writer was locked out")
            finally:
                other.close()
            super()._insert_approval(key, op, digest)

    Watching(tmp_path).request_approval(KEY, 3, B)
    assert seen == ["second writer was locked out"]


def test_a_ledger_that_already_holds_a_different_request_refuses_even_without_an_approval_row(tmp_path):
    world = World(tmp_path)
    world._effect("approvals", "request", A, "request_approval", key=KEY)  # the state a kill used to leave behind
    with pytest.raises(ApprovalMismatch):
        world.request_approval(KEY, 3, B)
    assert world.approval_status(KEY) == "none" and world.key_conflicts() == 1
    world.request_approval(KEY, 3, A)  # the same request is still accepted
    assert world.approval_status(KEY) == "pending"


def test_a_repeat_of_the_same_request_is_idempotent(tmp_path):
    world = World(tmp_path)
    world.request_approval(KEY, 3, A)
    world.request_approval(KEY, 3, A)
    assert len(world.effect_rows()) == 1 and world.pending_count() == 1


def test_the_temporal_activity_raises_on_a_mismatch(tmp_path):
    """The activity does not catch the mismatch (a limit the README states). This runs the activity function itself in the
    SDK's activity test environment, with no server; whether the workflow then ends is not tested here."""
    pytest.importorskip("temporalio")
    from temporalio.testing import ActivityEnvironment

    from durable_agent_run.temporal_impl import Activities

    world = World(tmp_path)
    acts = Activities(world, model=None, probe=Probe(out=NullOut()))
    ActivityEnvironment().run(acts.request_approval, "r1", 0, A)
    world.decide_pending(True)
    with pytest.raises(ApprovalMismatch):
        ActivityEnvironment().run(acts.request_approval, "r1", 0, B)
    assert [r[1] for r in world.effect_rows()] == ["request"]  # still only A's request


def test_baseline_b_ends_a_mismatch_as_a_refusal_not_a_traceback(tmp_path):
    world = World(tmp_path)
    world.add_order({"order_id": "O-1", "customer": "cust-01", "total_cents": 99999, "status": "paid"})
    world.request_approval(idempotency_key("r1", 0), 0, A)
    world.decide_pending(True)  # a person approved refund A under this run id and step
    ctx = DirectContext("r1", world, model=None, probe=Probe(out=NullOut()), keyed=True)
    result = asyncio.run(ctx.tool("issue_refund", {"order_id": "O-1", "amount_cents": 42290, "reason": "reworded"}))
    assert result == {"ok": False, "error": "approval mismatch"}
    assert [r[1] for r in world.effect_rows()] == ["request"]  # nothing was refunded
