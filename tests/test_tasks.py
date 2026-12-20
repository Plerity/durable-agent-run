from collections import Counter
import json
from pathlib import Path

import pytest

from durable_agent_run.models import ReplayModel, TapeMiss, messages_hash, split_chunks
from durable_agent_run.tasks import TASK_TYPES, build_set, make_tasks, oracle_rows, read_set, script, write_set

DATA = Path(__file__).resolve().parent.parent / "data"


@pytest.mark.parametrize("name,seed,n", [("dev", 11, 30), ("eval", 2026, 300)])
def test_the_committed_task_files_are_what_the_seed_generates(tmp_path, name, seed, n):
    out = tmp_path / f"{name}.jsonl"
    write_set(out, build_set(seed, n, name))
    assert out.read_bytes() == (DATA / f"{name}_tasks.jsonl").read_bytes()


def test_tasks_are_balanced_and_made_up():
    tasks = make_tasks(2026, 300, "eval")
    assert Counter(t["type"] for t in tasks) == {k: 60 for k in TASK_TYPES}
    assert len({t["task_id"] for t in tasks}) == 300
    assert len({t["order"]["order_id"] for t in tasks}) == 300  # one order per task
    assert {t["order"]["customer"][:5] for t in tasks} == {"cust-"}


def test_the_dev_and_eval_sets_share_no_task():
    dev = {json.dumps(t["order"], sort_keys=True) for t in make_tasks(11, 30, "dev")}
    held_out = {json.dumps(t["order"], sort_keys=True) for t in make_tasks(2026, 300, "eval")}
    assert not dev & held_out


def test_no_task_repeats_an_identical_effect():
    # A repeated identical row is how a duplicate is counted, so the scripts must never contain one.
    for rec in read_set(DATA / "eval_tasks.jsonl"):
        rows = oracle_rows(rec["task"])
        assert len(rows) == len(set(rows)), rec["task"]["task_id"]


def test_every_conversation_has_a_tape_entry_and_a_miss_is_loud():
    rec = read_set(DATA / "dev_tasks.jsonl")[0]
    assert len(rec["tape"]) == len(script(rec["task"]))
    model = ReplayModel(rec["tape"])
    with pytest.raises(TapeMiss):
        list(model.stream([{"role": "user", "content": "something never recorded"}]))
    entry = rec["tape"][0]
    assert entry["hash"] and entry["input_tokens"] > 0 and entry["output_tokens"] > 0


def test_split_chunks_reassembles():
    for text in ("a", "abcdef", "x" * 97):
        pieces = split_chunks(text)
        assert "".join(pieces) == text and 1 <= len(pieces) <= 6 and min(map(len, pieces)) > 0


def test_the_tape_is_what_the_agent_actually_asked(tmp_path):
    from durable_agent_run.agent import initial_messages

    rec = read_set(DATA / "dev_tasks.jsonl")[1]
    first = messages_hash(initial_messages(rec["task"]))
    assert rec["tape"][0]["hash"] == first
    assert json.loads(rec["tape"][0]["text"])["tool"] == "lookup_order"
