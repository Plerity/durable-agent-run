"""One run, killed once in the middle of a tool call, resumed from the journal.

From a checkout:  PYTHONPATH=src python examples/one_run.py
"""

import asyncio
from pathlib import Path
import tempfile

from durable_agent_run.harness import Opts, supervise
from durable_agent_run.tasks import build_set


def main() -> None:
    record = build_set(11, 5, "example")[1]  # a bill-and-receipt task and its recorded model replies
    kill_here = [{"op": 3, "site": "service.after_apply"}]  # the charge is applied; the reply is not back
    with tempfile.TemporaryDirectory() as tmp:
        opts = Opts(impl="journal", workdir=Path(tmp), latency_ms=2, chunk_ms=1)
        out = asyncio.run(supervise(opts, record, Path(tmp) / "run", kill_here, hours=1))
    charges = sum(row[3] for row in out["ledger"] if row[1] == "charge")
    print("worker exit codes:", out["returncodes"])  # -9 is SIGKILL, 0 is a finished run
    print("charges recorded:", charges)
    print("repeated keys the service recognised:", out["dedupe_hits"])
    print("final answer:", out["final"])


if __name__ == "__main__":
    main()
