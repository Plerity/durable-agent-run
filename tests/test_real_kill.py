"""Real worker processes, real SIGKILL. Each test starts Python worker processes through the
harness, kills one from outside at a named position, restarts it, and counts the ledger."""

import asyncio
import json
import signal
import sqlite3

import pytest

from durable_agent_run.harness import Opts, supervise

SIGKILL = -signal.SIGKILL
STATUS, BILL, TICKET, FILE, REFUND = range(5)  # indexes into dev_records


def run(tmp_path, rec, impl="journal", mode="site", plan=None, legacy=(), hours=3):
    opts = Opts(impl=impl, mode=mode, workdir=tmp_path, legacy=tuple(legacy), latency_ms=2, chunk_ms=1)
    return asyncio.run(supervise(opts, rec, tmp_path / f"{impl}-{rec['task']['task_id']}", plan, hours))


def reference(tmp_path, rec, **kw):
    return run(tmp_path / "ref", rec, mode="none", **kw)


def charge_count(result):
    return sum(row[3] for row in result["ledger"] if row[1] == "charge")


@pytest.mark.parametrize("site", ["tool.intent_journaled", "service.before_apply", "service.after_apply", "tool.response_received"])
def test_journal_applies_the_charge_once_whatever_the_kill_position(tmp_path, dev_records, site):
    rec = dev_records[BILL]
    ref = reference(tmp_path, rec)
    out = run(tmp_path, rec, plan=[{"op": 3, "site": site}])
    assert out["returncodes"] == [SIGKILL, 0]  # the first worker died by SIGKILL, the second finished
    assert out["finished"] and out["duplicates"] == 0 and charge_count(out) == 1
    assert out["digest"] == ref["digest"]
    assert out["kills_fired"][0]["site"] == site


def test_a_kill_after_the_apply_makes_the_service_answer_a_repeated_key(tmp_path, dev_records):
    out = run(tmp_path, dev_records[BILL], plan=[{"op": 3, "site": "service.after_apply"}])
    assert out["dedupe_hits"] == 1
    before = run(tmp_path / "b", dev_records[BILL], plan=[{"op": 3, "site": "service.before_apply"}])
    assert before["dedupe_hits"] == 0  # the effect had not landed, so there was nothing to recognise


def test_a_service_that_ignores_keys_applies_a_message_twice_if_the_kill_is_after_the_apply(tmp_path, dev_records):
    rec = dev_records[STATUS]  # ops: 0 model, 1 lookup, 2 model, 3 send_message, 4 final
    kw = {"legacy": ["send_message"]}
    after = run(tmp_path / "a", rec, plan=[{"op": 3, "site": "service.after_apply"}], **kw)
    before = run(tmp_path / "b", rec, plan=[{"op": 3, "site": "service.before_apply"}], **kw)
    assert after["duplicates"] == 1  # the one case the journal cannot fix: the service cannot tell
    assert before["duplicates"] == 0
    assert after["finished"] and before["finished"]


def test_the_same_kill_with_an_idempotent_service_leaves_one_message(tmp_path, dev_records):
    out = run(tmp_path, dev_records[STATUS], plan=[{"op": 3, "site": "service.after_apply"}])
    assert out["duplicates"] == 0


def test_the_naive_baseline_charges_twice(tmp_path, dev_records):
    out = run(tmp_path, dev_records[BILL], impl="naive", plan=[{"op": 3, "site": "service.after_apply"}])
    assert out["returncodes"] == [SIGKILL, 0]
    assert charge_count(out) == 2 and out["duplicates"] == 1


def test_stable_keys_alone_stop_the_duplicate_but_repeat_every_model_call(tmp_path, dev_records):
    out = run(tmp_path, dev_records[BILL], impl="restart-keyed", plan=[{"op": 3, "site": "service.after_apply"}])
    assert charge_count(out) == 1 and out["duplicates"] == 0
    assert out["extra_model_calls"] == 2  # steps 0 and 2 ran again


def test_a_kill_mid_stream_costs_one_model_call_with_the_journal_and_more_without(tmp_path, dev_records):
    plan = [{"op": 2, "site": "model.chunk", "chunk": 3}]
    journal = run(tmp_path / "j", dev_records[BILL], plan=plan)
    naive = run(tmp_path / "n", dev_records[BILL], impl="naive", plan=plan)
    assert journal["extra_model_calls"] == 1 and journal["tokens_respent"] > 0
    assert naive["extra_model_calls"] == 2 and naive["tokens_respent"] > journal["tokens_respent"]
    assert journal["kills_fired"][0]["chunk"] == 3


def test_three_kills_in_one_run_each_a_separate_process(tmp_path, dev_records):
    plan = [{"op": 1, "site": "service.after_apply"}, {"op": 3, "site": "service.after_apply"}, {"op": 5, "site": "tool.response_received"}]
    out = run(tmp_path, dev_records[TICKET], plan=plan)
    assert out["returncodes"] == [SIGKILL, SIGKILL, SIGKILL, 0]
    assert out["incarnations"] == 4 and out["finished"] and out["duplicates"] == 0


def test_a_timed_kill_lands_wherever_the_process_happens_to_be(tmp_path, dev_records):
    out = run(tmp_path, dev_records[FILE], mode="timed", plan=[0.25])
    assert out["finished"] and out["duplicates"] == 0
    if out["kills_fired"]:
        assert out["kills_fired"][0]["timed"] is True and out["returncodes"][0] == SIGKILL


def test_resume_latency_is_measured_after_a_kill(tmp_path, dev_records):
    out = run(tmp_path, dev_records[BILL], plan=[{"op": 3, "site": "service.after_apply"}])
    assert len(out["resume_ms"]) == 1 and out["resume_ms"][0] > 0


# ---- approvals --------------------------------------------------------------------------------


def test_a_parked_run_holds_no_process_and_resumes_after_hours_of_simulated_time(tmp_path, dev_records):
    out = run(tmp_path, dev_records[REFUND], mode="none", hours=6)
    assert out["returncodes"] == [75, 0] and out["parks"] == 1  # the first process exited: nothing waited for the person
    assert out["sim_hours_waited"] == 6
    assert sorted(r[1] for r in out["ledger"]) == ["refund", "request", "send"] and out["duplicates"] == 0
    db = sqlite3.connect(tmp_path / f"journal-{dev_records[REFUND]['task']['task_id']}" / "journal.db")
    at = {t: a for t, a in db.execute("SELECT type, at FROM journal WHERE op=3")}
    assert at["approval_resolved"] - at["parked"] >= 6 * 3600  # six simulated hours between the two


@pytest.mark.parametrize("site", ["approval.request_journaled", "approval.row_created", "approval.decision_read", "tool.response_received"])
def test_a_kill_around_the_approval_neither_loses_nor_repeats_it(tmp_path, dev_records, site):
    out = run(tmp_path, dev_records[REFUND], plan=[{"op": 3, "site": site}])
    assert out["finished"] and out["duplicates"] == 0
    assert sorted(r[1] for r in out["ledger"]) == ["refund", "request", "send"]
    assert SIGKILL in out["returncodes"] and 75 in out["returncodes"]


def test_the_naive_baseline_asks_the_approver_twice_when_killed_while_waiting(tmp_path, dev_records):
    out = run(tmp_path, dev_records[REFUND], impl="naive", plan=[{"op": 3, "site": "approval.row_created"}])
    assert sum(r[3] for r in out["ledger"] if r[1] == "request") == 2


def test_worker_events_are_json_lines_and_end_with_finished(tmp_path, dev_records):
    out = run(tmp_path, dev_records[STATUS], mode="none")
    assert out["finished"]
    assert json.loads((tmp_path / f"journal-{dev_records[STATUS]['task']['task_id']}" / "result.json").read_text())["final"] == out["final"]


def test_a_run_restarted_after_it_finished_finishes_again_without_new_effects(tmp_path, dev_records):
    """A kill can land after the final row is committed and before the process exits (found by the timed mode)."""
    import subprocess
    import sys

    from conftest import write_task

    rec = dev_records[BILL]
    run_dir = tmp_path / "run"
    task_file = write_task(run_dir, rec)
    cmd = [sys.executable, "-m", "durable_agent_run.worker", "--impl", "journal", "--dir", str(run_dir), "--run-id", "r1", "--task-file", str(task_file)]
    first = subprocess.run(cmd, capture_output=True, text=True)
    (run_dir / "result.json").unlink()  # the process died before it wrote this
    second = subprocess.run(cmd, capture_output=True, text=True)
    assert first.returncode == second.returncode == 0, second.stderr
    assert '"ev":"op_begin"' not in second.stdout  # every step was replayed from the journal
    assert json.loads((run_dir / "result.json").read_text())["final"]
