import asyncio
import json

from durable_agent_run.agent import SYSTEM, Action, initial_messages, parse_action, run_agent
from durable_agent_run.tools import TOOLS, validate_args


def test_parse_action_forms():
    assert parse_action('{"final": "done"}') == Action("final", final="done")
    call = parse_action('{"tool": "lookup_order", "args": {"order_id": "O-1"}}')
    assert (call.kind, call.name, call.args) == ("tool", "lookup_order", {"order_id": "O-1"})
    fenced = parse_action('```json\n{"final": "ok"}\n```')
    assert fenced.kind == "final"


def test_parse_action_rejects_everything_else():
    for text in ("", "sure, I will do it", "[1]", '{"tool": "x"}', '{"final": 3}', '{"tool": 1, "args": {}}'):
        assert parse_action(text).kind == "invalid", text


def test_system_prompt_lists_every_tool_and_the_approval_rule():
    for name in TOOLS:
        assert name in SYSTEM
    assert "approval" in SYSTEM


def test_validate_args():
    assert validate_args("charge_card", {"account": "a", "amount_cents": 5, "memo": "m"}) is None
    assert "missing" in validate_args("charge_card", {"account": "a"})
    assert "positive" in validate_args("issue_refund", {"order_id": "o", "amount_cents": 0, "reason": "r"})
    assert "positive" in validate_args("issue_refund", {"order_id": "o", "amount_cents": True, "reason": "r"})
    assert "unknown" in validate_args("nope", {})


class ScriptCtx:
    """A context that answers from a list and records what the agent asked."""

    def __init__(self, replies):
        self.replies, self.model_inputs, self.tool_calls = list(replies), [], []

    async def model(self, messages):
        self.model_inputs.append(list(messages))
        return type("R", (), {"text": self.replies.pop(0)})()

    async def tool(self, name, args):
        self.tool_calls.append((name, args))
        return {"ok": True}


def test_agent_loop_alternates_model_and_tool_and_returns_the_final_text():
    ctx = ScriptCtx([json.dumps({"tool": "lookup_order", "args": {"order_id": "O-1"}}), json.dumps({"final": "done"})])
    out = asyncio.run(run_agent(ctx, {"instruction": "do it"}))
    assert out == "done"
    assert ctx.tool_calls == [("lookup_order", {"order_id": "O-1"})]
    assert ctx.model_inputs[0] == initial_messages({"instruction": "do it"})
    assert ctx.model_inputs[1][-1]["content"].startswith("Tool result for lookup_order")


def test_agent_asks_again_after_an_unparseable_reply():
    ctx = ScriptCtx(["no idea", json.dumps({"final": "ok"})])
    assert asyncio.run(run_agent(ctx, {"instruction": "x"})) == "ok"
    assert "not one JSON object" in ctx.model_inputs[1][-1]["content"]
    assert ctx.tool_calls == []


def test_agent_stops_at_the_step_limit():
    call = json.dumps({"tool": "lookup_order", "args": {"order_id": "O-1"}})
    ctx = ScriptCtx([call] * 50)
    assert asyncio.run(run_agent(ctx, {"instruction": "x"})).startswith("stopped")
