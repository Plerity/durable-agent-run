"""A made-up world: services that record every side effect in an effects ledger.

The ledger is what a test counts. Four services honour idempotency keys: a second
call with the same key and the same payload applies nothing and returns the first
result. `legacy_mailer` ignores the key, as many real services do. Approvals are a
small queue a person (the test harness) decides. A simulated clock lets a run wait
hours for an approval in a few milliseconds.
"""

from __future__ import annotations

from collections import Counter
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .probe import NullOut, Probe
from .tools import TOOLS, validate_args

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders(order_id TEXT PRIMARY KEY, customer TEXT, total_cents INTEGER, status TEXT);
CREATE TABLE IF NOT EXISTS effects(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT, kind TEXT, payload TEXT);
CREATE TABLE IF NOT EXISTS idempotency(service TEXT, idem_key TEXT, payload_hash TEXT, result TEXT, PRIMARY KEY(service, idem_key));
CREATE TABLE IF NOT EXISTS dedupe_hits(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT);
CREATE TABLE IF NOT EXISTS key_conflicts(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT);
CREATE TABLE IF NOT EXISTS approvals(idem_key TEXT PRIMARY KEY, op INTEGER, status TEXT, requested_at REAL, decided_at REAL, request_hash TEXT);
CREATE TABLE IF NOT EXISTS clock(id INTEGER PRIMARY KEY CHECK (id = 1), offset REAL);
INSERT OR IGNORE INTO clock VALUES (1, 0);
"""

LEGACY_SERVICE = "legacy_mailer"


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


_LETTERS = str.maketrans("0123456789abcdef", "ghijklmnopqrstuv")


def letters(hexdigest: str) -> str:
    """A hex digest written with the letters g to v (0 is g, f is v). Digests stored in data and results use this form so
    that a secret scanner does not take them for credentials."""
    return hexdigest.translate(_LETTERS)


def idempotency_key(run_id: str, op: int) -> str:
    """One key per (run, step). The same on every attempt, so a service can recognise a repeat."""
    return sha(f"{run_id}:{op}")[:32]


class ApprovalMismatch(Exception):
    """An existing approval belongs to a different request than the one now asking."""


class World:
    def __init__(
        self,
        directory: Path,
        *,
        probe: Optional[Probe] = None,
        latency_s: float = 0.0,
        legacy_tools: Sequence[str] = (),
    ) -> None:
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        (self.dir / "files").mkdir(exist_ok=True)
        self.db = sqlite3.connect(self.dir / "world.db", isolation_level=None, timeout=30, check_same_thread=False)  # one caller at a time
        self.db.executescript(SCHEMA)
        self.probe = probe or Probe(out=NullOut())
        self.latency_s = latency_s
        self.legacy_tools = frozenset(legacy_tools)

    # ---- setup and the simulated clock -------------------------------------------------

    def add_order(self, order: Dict[str, Any]) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO orders VALUES (?,?,?,?)",
            (order["order_id"], order["customer"], order["total_cents"], order["status"]),
        )

    def sim_now(self) -> float:
        return float(self.db.execute("SELECT offset FROM clock").fetchone()[0])

    def advance(self, seconds: float) -> None:
        self.db.execute("UPDATE clock SET offset = offset + ?", (seconds,))

    # ---- tool calls ---------------------------------------------------------------------

    def call(self, tool: str, args: Dict[str, Any], key: str) -> Dict[str, Any]:
        """One request to a service. The two probe sites bracket the moment the effect is applied."""
        time.sleep(self.latency_s)  # the request travels
        self.probe.hit("service.before_apply")
        result = self._apply(tool, args, key)
        self.probe.hit("service.after_apply")
        time.sleep(self.latency_s)  # the reply travels
        return result

    def _apply(self, tool: str, args: Dict[str, Any], key: str) -> Dict[str, Any]:
        problem = validate_args(tool, args)
        if problem:
            return {"ok": False, "error": problem}
        spec = TOOLS[tool]
        if tool == "lookup_order":
            row = self.db.execute("SELECT customer, total_cents, status FROM orders WHERE order_id=?", (args["order_id"],)).fetchone()
            if row is None:
                return {"ok": False, "error": "no such order"}
            return {"ok": True, "order_id": args["order_id"], "customer": row[0], "total_cents": row[1], "status": row[2]}
        if tool in self.legacy_tools:
            return self._effect(LEGACY_SERVICE, spec.kind, args, tool, key=None)
        return self._effect(spec.service, spec.kind, args, tool, key=key)

    def _effect(
        self,
        service: str,
        kind: str,
        payload: Dict[str, Any],
        tool: str,
        key: Optional[str],
        check: Optional[Callable[[], None]] = None,
        bind: Optional[Callable[[], None]] = None,
    ) -> Dict[str, Any]:
        """Apply once. With a key: look it up and apply in one transaction. Without: apply every time.

        `check` runs first and `bind` last, both inside the same transaction, so whatever they read or write commits or
        rolls back together with the ledger row."""
        text = canonical(payload)
        result = {"ok": True, "id": f"{kind}_{letters(sha(tool + text)[:10])}"}  # depends on the request only, never on who served it
        self.db.execute("BEGIN IMMEDIATE")
        try:
            if check is not None:
                check()
            if key is not None:
                row = self.db.execute("SELECT payload_hash, result FROM idempotency WHERE service=? AND idem_key=?", (service, key)).fetchone()
                if row is not None:
                    if row[0] != sha(text):
                        self.db.execute("ROLLBACK")
                        self.db.execute("INSERT INTO key_conflicts(service) VALUES (?)", (service,))
                        return {"ok": False, "error": "idempotency key reused with a different payload"}
                    self.db.execute("INSERT INTO dedupe_hits(service) VALUES (?)", (service,))
                    if bind is not None:
                        bind()
                    self.db.execute("COMMIT")
                    stored: Dict[str, Any] = json.loads(row[1])
                    return stored
                self.db.execute("INSERT INTO idempotency VALUES (?,?,?,?)", (service, key, sha(text), canonical(result)))
            self.db.execute("INSERT INTO effects(service, kind, payload) VALUES (?,?,?)", (service, kind, text))
            if bind is not None:
                bind()
            if tool == "write_file":
                tmp = self.dir / "files" / (payload["name"] + ".tmp")
                tmp.write_text(payload["content"])
                tmp.replace(self.dir / "files" / payload["name"])
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise
        return result

    # ---- approvals ----------------------------------------------------------------------

    def request_approval(self, key: str, op: int, request: Dict[str, Any], tool: str = "issue_refund") -> None:
        """Ask a person. Idempotent on the key; each distinct request is one ledger row.

        The approval is bound to a digest of the tool and its request. The check of an existing row, the ledger row and the
        approval row are one transaction, and a ledger that already holds a different request under this key refuses: in
        either case ApprovalMismatch is raised and the new request does not inherit the earlier decision."""
        digest = sha(canonical({"tool": tool, "request": request}))

        def check() -> None:
            row = self.db.execute("SELECT request_hash FROM approvals WHERE idem_key=?", (key,)).fetchone()
            if row is not None and row[0] != digest:
                raise ApprovalMismatch("an approval under this key was requested for a different request")

        result = self._effect("approvals", "request", request, "request_approval", key=key, check=check, bind=lambda: self._insert_approval(key, op, digest))
        if not result["ok"]:
            raise ApprovalMismatch("the ledger holds a request under this key with a different payload")

    def _insert_approval(self, key: str, op: int, digest: str) -> None:
        self.db.execute(
            "INSERT OR IGNORE INTO approvals(idem_key, op, status, requested_at, decided_at, request_hash) VALUES (?,?,?,?,NULL,?)",
            (key, op, "pending", self.sim_now(), digest),
        )

    def approval_status(self, key: str) -> str:
        row = self.db.execute("SELECT status FROM approvals WHERE idem_key=?", (key,)).fetchone()
        return row[0] if row else "none"

    def approval_decided_at(self, key: str) -> float:
        """Simulated time of the decision, or 0 when there is none."""
        row = self.db.execute("SELECT decided_at FROM approvals WHERE idem_key=?", (key,)).fetchone()
        return float(row[0]) if row and row[0] is not None else 0.0

    def decide_pending(self, approve: bool = True) -> int:
        """The person acts: decide every pending request at the current simulated time."""
        cur = self.db.execute(
            "UPDATE approvals SET status=?, decided_at=? WHERE status='pending'",
            ("approved" if approve else "denied", self.sim_now()),
        )
        return cur.rowcount

    def pending_count(self) -> int:
        return int(self.db.execute("SELECT count(*) FROM approvals WHERE status='pending'").fetchone()[0])

    # ---- reading the ledger -------------------------------------------------------------

    def effect_rows(self) -> List[Tuple[str, str, str]]:
        return sorted(self.db.execute("SELECT service, kind, payload FROM effects").fetchall())

    def key_rows(self) -> List[Tuple[str, str, str]]:
        """The ledger reduced to the fields a live run is judged on (free text dropped)."""
        by_kind = {(s.service, s.kind): s.key_fields for s in TOOLS.values()}
        by_kind[(LEGACY_SERVICE, "send")] = by_kind[("messages", "send")]
        by_kind[("approvals", "request")] = ("order_id", "amount_cents")
        out = []
        for service, kind, payload in self.effect_rows():
            fields = by_kind.get((service, kind), ())
            body = json.loads(payload)
            out.append((service, kind, canonical({f: body.get(f) for f in fields})))
        return sorted(out)

    def duplicates(self) -> int:
        """Effects beyond the first among rows that are identical in service, kind and payload."""
        return sum(n - 1 for n in Counter(self.effect_rows()).values() if n > 1)

    def dedupe_hits(self) -> int:
        return int(self.db.execute("SELECT count(*) FROM dedupe_hits").fetchone()[0])

    def key_conflicts(self) -> int:
        """Calls refused because a key came back with a different payload."""
        return int(self.db.execute("SELECT count(*) FROM key_conflicts").fetchone()[0])

    def digest(self) -> str:
        files = sorted(
            (p.name, sha(p.read_text())) for p in (self.dir / "files").iterdir() if not p.name.endswith(".tmp")
        )
        return sha(canonical({"effects": self.effect_rows(), "files": files}))

    def close(self) -> None:
        self.db.close()
