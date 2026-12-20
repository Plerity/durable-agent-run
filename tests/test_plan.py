from collections import Counter

from durable_agent_run.harness import INFLIGHT_SITES, plan_delays, plan_kills, plan_rank, sites_for
from durable_agent_run.probe import APPROVAL_SITES

OPS = [
    {"op": 0, "kind": "model", "name": "model", "chunks": 6},
    {"op": 1, "kind": "tool", "name": "lookup_order", "chunks": 0},
    {"op": 2, "kind": "model", "name": "model", "chunks": 6},
    {"op": 3, "kind": "tool", "name": "charge_card", "chunks": 0},
    {"op": 4, "kind": "model", "name": "model", "chunks": 6},
    {"op": 5, "kind": "tool", "name": "issue_refund", "chunks": 0},
    {"op": 6, "kind": "model", "name": "model", "chunks": 6},
]


def test_a_plan_is_reproducible_from_its_seed_and_run_id():
    assert plan_kills(2026, "eval-0001", OPS, "journal") == plan_kills(2026, "eval-0001", OPS, "journal")
    assert plan_kills(2026, "eval-0001", OPS, "journal") != plan_kills(2027, "eval-0001", OPS, "journal") or plan_kills(
        2026, "eval-0002", OPS, "journal"
    ) != plan_kills(2027, "eval-0002", OPS, "journal")
    assert plan_delays(2026, "eval-0001", "journal") == plan_delays(2026, "eval-0001", "journal")


def test_one_to_three_distinct_kills_in_execution_order():
    counts = Counter()
    for i in range(400):
        plan = plan_kills(1, f"run-{i}", OPS, "journal")
        counts[len(plan)] += 1
        ranks = [plan_rank(k, OPS, "journal") for k in plan]
        assert ranks == sorted(set(ranks))  # strictly increasing: a later kill is always reachable
        for k in plan:
            assert k["site"] in sites_for(OPS[k["op"]], "journal")
            if k["site"] == "model.chunk":
                assert 1 <= k["chunk"] <= 5
    assert set(counts) == {1, 2, 3} and min(counts.values()) > 80


def test_the_step_is_drawn_uniformly():
    hits = Counter(plan_kills(1, f"run-{i}", OPS, "journal")[0]["op"] for i in range(3000))
    # the first kill of a sorted plan skews early, so look at every kill of single-kill plans instead
    singles = Counter()
    for i in range(6000):
        plan = plan_kills(2, f"s-{i}", OPS, "journal")
        if len(plan) == 1:
            singles[plan[0]["op"]] += 1
    expected = sum(singles.values()) / len(OPS)
    assert len(singles) == len(OPS)
    assert max(abs(n - expected) for n in singles.values()) < 0.2 * expected, singles
    assert set(hits) == set(range(len(OPS)))


def test_mid_stream_and_mid_tool_positions_are_both_drawn():
    seen = Counter(k["site"] for i in range(2000) for k in plan_kills(3, f"r-{i}", OPS, "journal"))
    for site in ("model.chunk", "service.before_apply", "service.after_apply", "tool.response_received", "approval.row_created"):
        assert seen[site] > 20, (site, seen)


def test_an_approval_step_has_the_approval_positions_first():
    assert sites_for(OPS[5], "journal")[: len(APPROVAL_SITES)] == list(APPROVAL_SITES)
    assert "approval.request_journaled" not in sites_for(OPS[3], "journal")


def test_the_temporal_family_has_no_journal_positions():
    for op in OPS:
        assert "journal.completed" not in sites_for(op, "temporal")
    assert "approval.decision_read" not in sites_for(OPS[5], "temporal")


def test_inflight_focus_keeps_only_effectful_tool_steps_and_in_call_positions():
    for i in range(300):
        for k in plan_kills(4, f"f-{i}", OPS, "journal", "inflight"):
            assert k["op"] in (3, 5) and k["site"] in INFLIGHT_SITES
