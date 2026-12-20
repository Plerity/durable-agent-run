"""Seeded synthetic tasks, the scripted policy that answers them, and the tapes recorded from it.

Everything is made up: order ids, customers, amounts. A task set is generated, not
collected: the same seed gives the same file, byte for byte. The replay tape of a
task is what the scripted policy said when the agent ran it once with no crash.
The policy is a rule-based script, not a language model; it exists so that 300
runs are deterministic and free. The live runs use real models.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import random
import tempfile
from typing import Any, Dict, Iterator, List, Sequence, Tuple

from .agent import run_agent
from .models import Chunk, estimate_tokens, messages_hash
from .naive import DirectContext
from .probe import NullOut, Probe
from .tools import TOOLS
from .world import LEGACY_SERVICE, World, canonical

TASK_TYPES = ("status_notice", "bill_and_receipt", "support_ticket", "report_file", "refund_with_approval")
STATUSES = ("delayed", "packed", "paid", "shipped", "processing")

_PHRASES = {
    "status_notice": (
        "Order {oid} may be running late. Look it up and send {customer} a short message saying where it stands.",
        "{customer} asked about order {oid}. Check it and send {customer} a short status message.",
        "Check order {oid}, then message {customer} with its status.",
    ),
    "bill_and_receipt": (
        "Order {oid} for {customer} is ready to bill. Charge the order total to account {customer}, then message {customer} a receipt.",
        "Bill account {customer} for the full total of order {oid}, then send {customer} a receipt message.",
        "Charge account {customer} the total of order {oid} and message {customer} the receipt.",
    ),
    "support_ticket": (
        "{customer} reports a problem with order {oid}. Open a ticket in the queue support, then message {customer} that it is logged.",
        "Log a ticket in the queue support about order {oid} for {customer}, then message {customer} to say so.",
        "Order {oid} has a complaint from {customer}. Create a ticket in the queue support and message {customer} to acknowledge it.",
    ),
    "report_file": (
        "Write a one-page summary of order {oid} to a file named {oid}-summary.txt, then message ops that it is written.",
        "Produce the file {oid}-summary.txt with a summary of order {oid}, then message ops that it is written.",
        "Order {oid} needs a summary file named {oid}-summary.txt. Write it, then message ops.",
    ),
    "refund_with_approval": (
        "{customer} is owed a refund of {refund} cents on order {oid}. Issue it (a person must approve it first), then message {customer} that it is done.",
        "Refund {refund} cents on order {oid} and message {customer} once it is done. A person must approve refunds.",
        "Process a refund of {refund} cents for order {oid} ({customer}), then message {customer} to confirm.",
    ),
}


def make_tasks(seed: int, n: int, prefix: str) -> List[Dict[str, Any]]:
    rng = random.Random(f"tasks:{seed}")
    tasks = []
    for i in range(n):
        kind = TASK_TYPES[i % len(TASK_TYPES)]
        total = rng.randrange(1500, 90000, 5)
        order = {
            "order_id": f"O-{1000 + i * 7 + rng.randrange(7)}",
            "customer": f"cust-{rng.randrange(1, 60):02d}",
            "total_cents": total,
            "status": rng.choice(STATUSES),
        }
        refund = rng.randrange(500, total, 5)
        phrase = rng.choice(_PHRASES[kind]).format(oid=order["order_id"], customer=order["customer"], refund=refund)
        tasks.append({"task_id": f"{prefix}-{i + 1:04d}", "type": kind, "order": order, "refund_cents": refund, "instruction": phrase})
    return tasks


def script(task: Dict[str, Any]) -> List[str]:
    """What the scripted policy replies at each model call, in order."""
    o = task["order"]
    oid, cust = o["order_id"], o["customer"]

    def tool(tool_name: str, /, **args: Any) -> str:
        return json.dumps({"tool": tool_name, "args": args})

    lookup = tool("lookup_order", order_id=oid)
    kind = task["type"]
    if kind == "status_notice":
        steps = [lookup, tool("send_message", to=cust, body=f"Your order {oid} is {o['status']}. We will write again when that changes.")]
        done = f"Told {cust} the status of order {oid}."
    elif kind == "bill_and_receipt":
        cents = o["total_cents"]
        steps = [
            lookup,
            tool("charge_card", account=cust, amount_cents=cents, memo=f"order {oid}"),
            tool("send_message", to=cust, body=f"Receipt: {cents / 100:.2f} charged for order {oid}. Thank you."),
        ]
        done = f"Charged {cust} for order {oid} and sent the receipt."
    elif kind == "support_ticket":
        steps = [
            lookup,
            tool("create_ticket", queue="support", title=f"Problem with order {oid}", body=f"{cust} reports a problem; order status is {o['status']}."),
            tool("send_message", to=cust, body=f"We opened a ticket about order {oid} and will reply there."),
        ]
        done = f"Opened a ticket for order {oid} and told {cust}."
    elif kind == "report_file":
        steps = [
            lookup,
            tool("write_file", name=f"{oid}-summary.txt", content=f"Order {oid}\nCustomer {cust}\nTotal {o['total_cents']} cents\nStatus {o['status']}\n"),
            tool("send_message", to="ops", body=f"Summary file {oid}-summary.txt is written."),
        ]
        done = f"Wrote the summary for order {oid} and told ops."
    else:
        cents = task["refund_cents"]
        steps = [
            lookup,
            tool("issue_refund", order_id=oid, amount_cents=cents, reason="partial refund"),
            tool("send_message", to=cust, body=f"We refunded {cents / 100:.2f} on order {oid}."),
        ]
        done = f"Refunded part of order {oid} to {cust} and confirmed."
    return steps + [json.dumps({"final": done})]


class ScriptedModel:
    """Answers from `script`, picking the reply by how many replies the conversation already holds."""

    name = "scripted-policy"

    def __init__(self, task: Dict[str, Any]) -> None:
        self.replies = script(task)

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        text = self.replies[sum(1 for m in messages if m["role"] == "assistant")]
        yield Chunk(text, estimate_tokens(canonical(messages)), estimate_tokens(text))


class _Capture:
    def __init__(self, inner: ScriptedModel) -> None:
        self.inner, self.name = inner, inner.name
        self.tape: List[Dict[str, Any]] = []

    def stream(self, messages: List[Dict[str, str]]) -> Iterator[Chunk]:
        chunks = list(self.inner.stream(messages))
        self.tape.append(
            {
                "hash": messages_hash(messages),
                "text": "".join(c.text for c in chunks),
                "input_tokens": sum(c.input_tokens for c in chunks),
                "output_tokens": sum(c.output_tokens for c in chunks),
            }
        )
        return iter(chunks)


class _BuildContext(DirectContext):
    def _wait_for_approval(self, op: int, args: Dict[str, Any]) -> str:  # a person approves at once while recording
        self.world.request_approval("build", op, {k: args.get(k) for k in ("order_id", "amount_cents", "reason")})
        self.world.decide_pending(True)
        return ""


def build_tape(task: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Run the agent once, with no crash, against the scripted policy and keep what it said."""
    capture = _Capture(ScriptedModel(task))
    with tempfile.TemporaryDirectory() as tmp:
        world = World(Path(tmp))
        world.add_order(task["order"])
        ctx = _BuildContext(task["task_id"], world, capture, Probe(out=NullOut()), keyed=True)
        asyncio.run(run_agent(ctx, task))
        world.close()
    return capture.tape


def build_set(seed: int, n: int, prefix: str) -> List[Dict[str, Any]]:
    out = []
    for task in make_tasks(seed, n, prefix):
        out.append({"task": task, "tape": build_tape(task)})
    return out


def write_set(path: Path, records: Sequence[Dict[str, Any]]) -> None:
    path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in records))


def read_set(path: Path) -> List[Dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def oracle_rows(task: Dict[str, Any], legacy_tools: Sequence[str] = ()) -> List[Tuple[str, str, str]]:
    """The ledger rows (key fields only) a correct run of the task leaves behind."""
    rows = []
    for text in script(task)[:-1]:
        call = json.loads(text)
        spec = TOOLS[call["tool"]]
        if not spec.effect:
            continue
        fields = {f: call["args"].get(f) for f in spec.key_fields}
        if spec.needs_approval:
            rows.append(("approvals", "request", canonical({"order_id": call["args"]["order_id"], "amount_cents": call["args"]["amount_cents"]})))
        service = LEGACY_SERVICE if call["tool"] in legacy_tools else spec.service
        rows.append((service, spec.kind, canonical(fields)))
    return sorted(rows)


__all__ = ["TASK_TYPES", "make_tasks", "script", "build_set", "write_set", "read_set", "oracle_rows", "ScriptedModel"]
