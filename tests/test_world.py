from pathlib import Path

from durable_agent_run.world import LEGACY_SERVICE, World, idempotency_key

ORDER = {"order_id": "O-1", "customer": "cust-01", "total_cents": 5000, "status": "paid"}
CHARGE = {"account": "cust-01", "amount_cents": 5000, "memo": "order O-1"}


def make_world(tmp_path: Path, **kw) -> World:
    w = World(tmp_path, **kw)
    w.add_order(ORDER)
    return w


def test_same_key_same_payload_applies_once(tmp_path):
    w = make_world(tmp_path)
    key = idempotency_key("run-1", 3)
    first = w.call("charge_card", CHARGE, key)
    second = w.call("charge_card", CHARGE, key)
    assert first == second and first["ok"]
    assert len(w.effect_rows()) == 1
    assert w.dedupe_hits() == 1
    assert w.duplicates() == 0


def test_different_keys_apply_twice(tmp_path):
    w = make_world(tmp_path)
    w.call("charge_card", CHARGE, "k1")
    w.call("charge_card", CHARGE, "k2")
    assert len(w.effect_rows()) == 2
    assert w.duplicates() == 1  # the ledger sees two identical charges


def test_key_reused_with_another_payload_is_refused(tmp_path):
    w = make_world(tmp_path)
    w.call("charge_card", CHARGE, "k1")
    refused = w.call("charge_card", {**CHARGE, "amount_cents": 1}, "k1")
    assert refused["ok"] is False and "idempotency key" in refused["error"]
    assert len(w.effect_rows()) == 1


def test_legacy_service_ignores_the_key(tmp_path):
    w = make_world(tmp_path, legacy_tools=["send_message"])
    msg = {"to": "cust-01", "body": "hello"}
    w.call("send_message", msg, "k1")
    w.call("send_message", msg, "k1")
    assert [r[0] for r in w.effect_rows()] == [LEGACY_SERVICE, LEGACY_SERVICE]
    assert w.duplicates() == 1


def test_a_result_does_not_depend_on_which_service_answered(tmp_path):
    a = make_world(tmp_path / "a")
    b = make_world(tmp_path / "b", legacy_tools=["send_message"])
    msg = {"to": "cust-01", "body": "hello"}
    assert a.call("send_message", msg, "k") == b.call("send_message", msg, "k")


def test_bad_arguments_never_reach_a_service(tmp_path):
    w = make_world(tmp_path)
    assert w.call("charge_card", {"account": "x"}, "k")["ok"] is False
    assert w.call("charge_card", {**CHARGE, "amount_cents": -5}, "k")["ok"] is False
    assert w.call("write_file", {"name": "../x", "content": "c"}, "k")["ok"] is False
    assert w.call("no_such_tool", {}, "k")["ok"] is False
    assert w.effect_rows() == []


def test_lookup_reads_and_records_nothing(tmp_path):
    w = make_world(tmp_path)
    out = w.call("lookup_order", {"order_id": "O-1"}, "k")
    assert out["customer"] == "cust-01" and out["total_cents"] == 5000
    assert w.call("lookup_order", {"order_id": "nope"}, "k")["ok"] is False
    assert w.effect_rows() == []


def test_write_file_lands_with_its_ledger_row_and_enters_the_digest(tmp_path):
    w = make_world(tmp_path)
    before = w.digest()
    w.call("write_file", {"name": "a.txt", "content": "one"}, "k")
    assert (tmp_path / "files" / "a.txt").read_text() == "one"
    assert w.digest() != before


def test_digest_ignores_keys_and_row_ids(tmp_path):
    a, b = make_world(tmp_path / "a"), make_world(tmp_path / "b")
    a.call("charge_card", CHARGE, "k-a")
    b.call("charge_card", CHARGE, "k-b")
    assert a.digest() == b.digest()


def test_approval_request_is_idempotent_and_decided_at_the_simulated_time(tmp_path):
    w = make_world(tmp_path)
    req = {"order_id": "O-1", "amount_cents": 100, "reason": "r"}
    w.request_approval("k", 3, req)
    w.request_approval("k", 3, req)
    assert w.approval_status("k") == "pending" and w.pending_count() == 1
    assert len(w.effect_rows()) == 1
    w.advance(3 * 3600)
    assert w.decide_pending(True) == 1
    assert w.approval_status("k") == "approved"
    assert w.sim_now() == 3 * 3600


def test_key_rows_keep_only_the_judged_fields(tmp_path):
    w = make_world(tmp_path)
    w.call("send_message", {"to": "cust-01", "body": "free text one"}, "k1")
    rows = w.key_rows()
    assert rows == [("messages", "send", '{"to":"cust-01"}')]
