"""The journal, in one process. A crash is simulated by an exception raised at a site;
the real SIGKILL tests are in test_real_kill.py."""

import asyncio
import io
import json
from pathlib import Path

import pytest

from durable_agent_run.agent import run_agent
from durable_agent_run.journal import APPROVAL_TTL_S, Journal, JournalContext, NonDeterminismError, Parked
from durable_agent_run.models import Chunk
from durable_agent_run.probe import Probe
from durable_agent_run.world import ApprovalMismatch, World

ORDER = {"order_id": "O-1", "customer": "cust-01", "total_cents": 5000, "status": "paid"}
CHARGE = {"tool": "charge_card", "args": {"account": "cust-01", "amount_cents": 5000, "memo": "m"}}
REFUND = {"tool": "issue_refund", "args": {"order_id": "O-1", "amount_cents": 100, "reason": "r"}}
TASK = {"instruction": "bill the customer"}


class CountingModel:
    name = "counting"

    def __init__(self, replies):
        self.replies, self.calls = replies, 0

    def stream(self, messages):
        text = self.replies[sum(1 for m in messages if m["role"] == "assistant")]
        self.calls += 1
        yield Chunk(text[:5], 10, 2)
        yield Chunk(text[5:], 0, 3)


class Crash(BaseException):
    """Stands in for a process death in these in-process tests."""


class CrashingProbe(Probe):
    def __init__(self, at=None):
        super().__init__(out=io.StringIO())
        self.at = at

    def hit(self, site, chunk=None):
        super().hit(site, chunk)
        if self.at == (self.op, site):
            raise Crash(site)


def attempt(tmp_path: Path, model, crash_at=None, run_id="r1", task=TASK):
    probe = CrashingProbe(crash_at)
    world = World(tmp_path, probe=probe)
    world.add_order(ORDER)
    journal = Journal(tmp_path / "journal.db", run_id, world)
    ctx = JournalContext(run_id, journal, world, model, probe)
    try:
        return asyncio.run(run_agent(ctx, task)), world, journal
    except Crash:
        return None, world, journal


REPLIES = [json.dumps(CHARGE), json.dumps({"final": "done"})]


def test_a_finished_run_replays_without_calling_anything(tmp_path):
    model = CountingModel(REPLIES)
    out, world, _ = attempt(tmp_path, model)
    assert out == "done" and model.calls == 2 and len(world.effect_rows()) == 1
    again = CountingModel(REPLIES)
    out2, world2, _ = attempt(tmp_path, again)
    assert out2 == "done"
    assert again.calls == 0  # every model step came from the journal
    assert len(world2.effect_rows()) == 1 and world2.dedupe_hits() == 0  # and no tool call was made


@pytest.mark.parametrize("site", ["tool.intent_journaled", "service.before_apply", "service.after_apply", "tool.response_received"])
def test_a_crash_inside_the_tool_call_applies_the_effect_once(tmp_path, site):
    out, world, journal = attempt(tmp_path, CountingModel(REPLIES), crash_at=(1, site))
    assert out is None
    assert "started" in journal.ops[1] and "completed" not in journal.ops[1]  # in flight
    applied_before = len(world.effect_rows())
    assert applied_before == (1 if site in ("service.after_apply", "tool.response_received") else 0)
    out, world, _ = attempt(tmp_path, CountingModel(REPLIES))
    assert out == "done"
    assert len(world.effect_rows()) == 1 and world.duplicates() == 0


def test_a_crash_before_the_intent_row_leaves_nothing_to_recover(tmp_path):
    out, world, journal = attempt(tmp_path, CountingModel(REPLIES), crash_at=(0, "journal.completed"))
    assert out is None and 1 not in journal.ops and world.effect_rows() == []
    out, world, _ = attempt(tmp_path, CountingModel(REPLIES))
    assert out == "done" and len(world.effect_rows()) == 1


def test_a_crash_mid_stream_calls_the_model_again_for_that_step_only(tmp_path):
    first = CountingModel(REPLIES)
    out, _, journal = attempt(tmp_path, first, crash_at=(0, "model.stream_done"))
    assert out is None and "completed" not in journal.ops[0]
    second = CountingModel(REPLIES)
    out, _, _ = attempt(tmp_path, second)
    assert out == "done" and second.calls == 2  # step 0 again, then the final reply


def test_the_second_attempt_sends_the_same_key(tmp_path):
    _, _, journal = attempt(tmp_path, CountingModel(REPLIES), crash_at=(1, "service.after_apply"))
    key = journal.ops[1]["started"]["key"]
    _, _, journal = attempt(tmp_path, CountingModel(REPLIES))
    assert journal.ops[1]["started"]["key"] == key


def test_a_changed_input_on_replay_is_refused_not_papered_over(tmp_path):
    attempt(tmp_path, CountingModel(REPLIES), crash_at=(1, "service.after_apply"))
    with pytest.raises(NonDeterminismError):
        attempt(tmp_path, CountingModel(REPLIES), task={"instruction": "a different task"})


def test_a_changed_tool_call_on_replay_is_refused(tmp_path):
    attempt(tmp_path, CountingModel(REPLIES), crash_at=(1, "service.after_apply"))
    other = [json.dumps({**CHARGE, "args": {**CHARGE["args"], "amount_cents": 1}}), json.dumps({"final": "x"})]
    # The model input is unchanged, so step 0 replays; step 1 is a different call than the journal holds.
    ctx_probe = CrashingProbe()
    world = World(tmp_path, probe=ctx_probe)
    world.add_order(ORDER)
    journal = Journal(tmp_path / "journal.db", "r1", world)
    ctx = JournalContext("r1", journal, world, CountingModel(REPLIES), ctx_probe)
    asyncio.run(ctx.model([m for m in __import__("durable_agent_run.agent", fromlist=["x"]).initial_messages(TASK)]))
    with pytest.raises(NonDeterminismError):
        asyncio.run(ctx.tool(*[json.loads(other[0])[k] for k in ("tool", "args")]))


def test_journal_rows_are_never_rewritten(tmp_path):
    _, _, journal = attempt(tmp_path, CountingModel(REPLIES))
    with pytest.raises(Exception):
        journal.record(1, "completed", {"result": {"ok": False}})


def refund_run(tmp_path):
    replies = [json.dumps(REFUND), json.dumps({"final": "refunded"})]
    return attempt(tmp_path, CountingModel(replies))


def test_an_approval_parks_the_run_and_resumes_after_the_decision(tmp_path):
    probe = CrashingProbe()
    world = World(tmp_path, probe=probe)
    world.add_order(ORDER)
    journal = Journal(tmp_path / "journal.db", "r1", world)
    ctx = JournalContext("r1", journal, world, CountingModel([json.dumps(REFUND), json.dumps({"final": "refunded"})]), probe)
    with pytest.raises(Parked):
        asyncio.run(run_agent(ctx, TASK))
    assert "parked" in journal.ops[0] or "parked" in journal.ops[1]
    assert [r[1] for r in world.effect_rows()] == ["request"]  # the approval request, no refund yet
    world.advance(6 * 3600)
    world.decide_pending(True)
    out, world2, journal2 = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "refunded"})]))
    assert out == "refunded"
    assert sorted(r[1] for r in world2.effect_rows()) == ["refund", "request"]
    assert journal2.ops[1]["approval_resolved"]["decision"] == "approved"


def test_a_denied_approval_runs_no_refund(tmp_path):
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)
    world.decide_pending(False)
    out, world2, _ = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "not refunded"})]))
    assert out == "not refunded"
    assert [r[1] for r in world2.effect_rows()] == ["request"]


def test_an_approval_nobody_answers_expires(tmp_path):
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)
    world.advance(APPROVAL_TTL_S + 1)
    out, world2, journal = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "gave up"})]))
    assert out == "gave up"
    assert journal.ops[1]["approval_resolved"]["decision"] == "expired"
    assert [r[1] for r in world2.effect_rows()] == ["request"]


def test_an_approval_granted_after_the_deadline_does_not_count(tmp_path):
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)
    world.advance(APPROVAL_TTL_S + 1)
    world.decide_pending(True)  # approved, but a second too late
    out, world2, journal = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "too late"})]))
    assert out == "too late"
    assert journal.ops[1]["approval_resolved"]["decision"] == "expired"
    assert [r[1] for r in world2.effect_rows()] == ["request"]  # asked once, never refunded


def test_an_approval_granted_just_before_the_deadline_counts(tmp_path):
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)
    world.advance(APPROVAL_TTL_S - 1)
    world.decide_pending(True)
    out, world2, _ = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "refunded"})]))
    assert out == "refunded" and sorted(r[1] for r in world2.effect_rows()) == ["refund", "request"]


def test_an_approval_granted_for_one_refund_cannot_be_spent_on_another(tmp_path):
    """A reused run id: the earlier approval (100 cents) must not authorise a different refund (200 cents)."""
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)  # refund A is requested and parks
    world.decide_pending(True)  # a person approves refund A
    for leftover in tmp_path.glob("journal.db*"):
        leftover.unlink()  # the journal is lost; the same run id starts again with a different refund
    other = {"tool": "issue_refund", "args": {"order_id": "O-1", "amount_cents": 200, "reason": "r"}}
    out, world2, journal = attempt(tmp_path, CountingModel([json.dumps(other), json.dumps({"final": "refused"})]))
    assert out == "refused"
    assert journal.ops[1]["approval_resolved"]["decision"] == "mismatch"
    assert [r[1] for r in world2.effect_rows()] == ["request"]  # only refund A was ever asked about; nothing was refunded


def test_the_same_request_after_a_restart_still_uses_its_approval(tmp_path):
    world = World(tmp_path)
    world.add_order(ORDER)
    with pytest.raises(Parked):
        attempt_raise(tmp_path)
    world.decide_pending(True)
    out, world2, _ = attempt(tmp_path, CountingModel([json.dumps(REFUND), json.dumps({"final": "refunded"})]))
    assert out == "refunded" and sorted(r[1] for r in world2.effect_rows()) == ["refund", "request"]


def test_the_approval_row_records_what_was_approved(tmp_path):
    world = World(tmp_path)
    req = {"order_id": "O-1", "amount_cents": 100, "reason": "r"}
    world.request_approval("k", 1, req)
    world.request_approval("k", 1, req)  # the same request again is fine
    with pytest.raises(ApprovalMismatch):
        world.request_approval("k", 1, {**req, "amount_cents": 101})
    with pytest.raises(ApprovalMismatch):
        world.request_approval("k", 1, req, tool="charge_card")


def attempt_raise(tmp_path):
    probe = CrashingProbe()
    world = World(tmp_path, probe=probe)
    world.add_order(ORDER)
    journal = Journal(tmp_path / "journal.db", "r1", world)
    ctx = JournalContext("r1", journal, world, CountingModel([json.dumps(REFUND), json.dumps({"final": "x"})]), probe)
    return asyncio.run(run_agent(ctx, TASK))
