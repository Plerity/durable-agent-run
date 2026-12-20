"""The agent loop. It knows nothing about durability.

It asks a context for a model reply and for a tool result, and nothing else. Three
contexts run this same function: a plain one (`naive.py`), the SQLite journal
(`journal.py`) and a Temporal workflow (`temporal_impl.py`).
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Dict, List, Optional, Protocol

from .tools import tool_help

MAX_STEPS = 12

SYSTEM = (
    "You are a back-office agent. Finish the task with the tools below.\n"
    "Reply with exactly one JSON object and nothing else. Either call one tool:\n"
    '{"tool": "<name>", "args": {...}}\n'
    "or, when the task is done, finish:\n"
    '{"final": "<one sentence saying what you did>"}\n'
    "The task says everything you need: do what it says, exactly once each, and do not ask questions. "
    "Call one tool at a time and wait for its result. Look the order up first. Tools:\n" + tool_help()
)


class Context(Protocol):
    async def model(self, messages: List[Dict[str, str]]) -> Any: ...

    async def tool(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]: ...


@dataclass(frozen=True)
class Action:
    kind: str  # "tool", "final" or "invalid"
    name: str = ""
    args: Optional[Dict[str, Any]] = None
    final: str = ""


def parse_action(text: str) -> Action:
    body = text.strip()
    if body.startswith("```"):  # tolerate a fenced reply; a model that adds one still means the object
        body = body.strip("`").removeprefix("json").strip()
    try:
        obj = json.loads(body)
    except ValueError:
        return Action("invalid")
    if isinstance(obj, dict) and isinstance(obj.get("final"), str):
        return Action("final", final=obj["final"])
    if isinstance(obj, dict) and isinstance(obj.get("tool"), str) and isinstance(obj.get("args"), dict):
        return Action("tool", name=obj["tool"], args=obj["args"])
    return Action("invalid")


def initial_messages(task: Dict[str, Any]) -> List[Dict[str, str]]:
    return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": task["instruction"]}]


def tool_result_message(name: str, result: Dict[str, Any]) -> Dict[str, str]:
    return {"role": "user", "content": f"Tool result for {name}: " + json.dumps(result, sort_keys=True)}


async def run_agent(ctx: Context, task: Dict[str, Any]) -> str:
    messages = initial_messages(task)
    for _ in range(MAX_STEPS):
        reply = await ctx.model(messages)
        messages.append({"role": "assistant", "content": reply.text})
        action = parse_action(reply.text)
        if action.kind == "final":
            return action.final
        if action.kind == "invalid":
            messages.append({"role": "user", "content": "That was not one JSON object in the required form. Reply again."})
            continue
        assert action.args is not None
        result = await ctx.tool(action.name, action.args)
        messages.append(tool_result_message(action.name, result))
    return "stopped: step limit reached"
