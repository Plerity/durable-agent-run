"""The made-up tools the agent can call, and the checks on their arguments.

Five tools change the world and one reads it. `issue_refund` needs a human
approval before it runs. Nothing here talks to a real service.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Dict, Optional, Tuple


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    args: Tuple[str, ...]
    effect: bool  # does a call change the world?
    service: str  # which made-up service answers
    kind: str  # what the service records
    needs_approval: bool = False
    key_fields: Tuple[str, ...] = ()  # the fields a live run is judged on (free text is excluded)


TOOLS: Dict[str, ToolSpec] = {
    t.name: t
    for t in (
        ToolSpec("lookup_order", "Read an order: customer, total, status.", ("order_id",), False, "orders", "read"),
        ToolSpec("send_message", "Send a message to a customer.", ("to", "body"), True, "messages", "send", key_fields=("to",)),
        ToolSpec(
            "charge_card",
            "Charge a customer's card.",
            ("account", "amount_cents", "memo"),
            True,
            "payments",
            "charge",
            key_fields=("account", "amount_cents"),
        ),
        ToolSpec("create_ticket", "Open a support ticket.", ("queue", "title", "body"), True, "tickets", "create", key_fields=("queue",)),
        ToolSpec("write_file", "Write a text file.", ("name", "content"), True, "files", "write", key_fields=("name",)),
        ToolSpec(
            "issue_refund",
            "Refund an order. A person must approve it first.",
            ("order_id", "amount_cents", "reason"),
            True,
            "payments",
            "refund",
            needs_approval=True,
            key_fields=("order_id", "amount_cents"),
        ),
    )
}

_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")


def validate_args(name: str, args: Any) -> Optional[str]:
    """Return a reason the call is malformed, or None. A malformed call never reaches a service."""
    spec = TOOLS.get(name)
    if spec is None:
        return f"unknown tool {name!r}"
    if not isinstance(args, dict):
        return "args must be an object"
    missing = [a for a in spec.args if a not in args]
    if missing:
        return "missing args: " + ", ".join(missing)
    if "amount_cents" in spec.args and (not isinstance(args["amount_cents"], int) or isinstance(args["amount_cents"], bool) or args["amount_cents"] <= 0):
        return "amount_cents must be a positive integer"
    if name == "write_file" and not (isinstance(args["name"], str) and _NAME.match(args["name"])):
        return "name must be a plain file name"
    return None


def tool_help() -> str:
    lines = []
    for spec in TOOLS.values():
        extra = " (needs a person's approval)" if spec.needs_approval else ""
        lines.append(f'- {spec.name}({", ".join(spec.args)}): {spec.description}{extra}')
    return "\n".join(lines)
