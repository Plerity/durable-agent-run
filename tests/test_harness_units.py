from durable_agent_run.harness import Incarnation, lost_work, ops_trace, percentile, resume_latencies, summarize


def inc(events, killed=None, t_spawn=0.0, rc=0):
    return Incarnation(events=events, returncode=rc, killed=killed, t_spawn=t_spawn, t_end=t_spawn + 9)


def model_op(op, tokens, done=True, t=1.0):
    evs = [{"ev": "op_begin", "op": op, "kind": "model", "name": "model", "t": t}]
    evs += [{"ev": "tokens", "op": op, "i": tokens[0], "o": tokens[1]}]
    if done:
        evs.append({"ev": "op_end", "op": op, "t": t + 0.1})
    return evs


def test_lost_work_counts_the_attempts_that_did_not_become_the_answer():
    first = inc(model_op(0, (100, 10)) + model_op(2, (120, 4), done=False), killed={"site": "model.chunk"}, rc=-9)
    second = inc(model_op(2, (120, 12)))
    out = lost_work([first, second])
    assert out["model_calls"] == 3 and out["extra_model_calls"] == 1
    assert out["tokens_spent"] == 110 + 124 + 132 and out["tokens_respent"] == 124


def test_lost_work_is_zero_when_nothing_repeats():
    out = lost_work([inc(model_op(0, (50, 5)) + model_op(2, (60, 6)))])
    assert out["extra_model_calls"] == 0 and out["tokens_respent"] == 0


def test_a_replayed_step_is_not_a_model_call():
    first = inc(model_op(0, (50, 5)), killed={"site": "journal.completed"}, rc=-9)
    second = inc([{"ev": "op_replay", "op": 0, "kind": "model"}] + model_op(2, (60, 6)))
    assert lost_work([first, second])["model_calls"] == 2


def test_resume_latency_runs_to_the_first_step_that_was_not_already_finished():
    first = inc([{"ev": "op_end", "op": 0}, {"ev": "op_end", "op": 1}], killed={"site": "x"}, t_spawn=0.0, rc=-9)
    second = inc(
        [{"ev": "op_replay", "op": 0}, {"ev": "op_replay", "op": 1}, {"ev": "op_begin", "op": 2, "kind": "model", "name": "m", "t": 0.5}],
        t_spawn=0.2,
    )
    assert resume_latencies([first, second]) == [0.5 - 0.2]


def test_resume_latency_for_a_restart_from_scratch_includes_the_repeated_steps():
    first = inc([{"ev": "op_end", "op": 0}, {"ev": "op_end", "op": 1}], killed={"site": "x"}, t_spawn=0.0, rc=-9)
    second = inc([{"ev": "op_begin", "op": 0, "t": 0.3}, {"ev": "op_begin", "op": 1, "t": 0.4}, {"ev": "op_begin", "op": 2, "t": 0.9}], t_spawn=0.0)
    assert resume_latencies([first, second]) == [0.9]


def test_a_park_is_not_a_restart_after_a_crash():
    first = inc([{"ev": "op_end", "op": 0}], killed=None, rc=75)
    second = inc([{"ev": "op_begin", "op": 1, "t": 5.0}])
    assert resume_latencies([first, second]) == []


def test_ops_trace_reads_the_steps_and_their_chunk_counts():
    events = [{"ev": "op_begin", "op": 0, "kind": "model", "name": "model"}, {"ev": "hit", "site": "model.chunk", "op": 0, "chunk": 6}]
    events += [{"ev": "op_begin", "op": 1, "kind": "tool", "name": "lookup_order"}]
    assert ops_trace(events) == [
        {"op": 0, "kind": "model", "name": "model", "chunks": 6},
        {"op": 1, "kind": "tool", "name": "lookup_order", "chunks": 0},
    ]


def test_percentile_and_summary_on_an_empty_set():
    assert percentile([], 0.95) is None
    assert percentile([1, 2, 3, 4, 100], 0.5) == 3
    assert summarize([])["runs"] == 0
