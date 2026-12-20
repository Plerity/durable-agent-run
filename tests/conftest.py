import ipaddress
import json
import os
from pathlib import Path
import socket
import sys

import pytest

SRC = str(Path(__file__).resolve().parent.parent / "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)
# Worker processes started by the tests must import the same source tree.
os.environ["PYTHONPATH"] = SRC + os.pathsep + os.environ.get("PYTHONPATH", "")

from durable_agent_run.tasks import build_set  # noqa: E402


@pytest.fixture(autouse=True)
def no_outside_network(monkeypatch):
    """Every connection to a machine other than this one fails. Tests need no network."""
    real = socket.socket.connect

    def guarded(self, address):
        host = address[0] if isinstance(address, tuple) else None
        if host is not None and host != "localhost" and not ipaddress.ip_address(host).is_loopback:
            raise OSError(f"test blocked a connection to {host}")
        return real(self, address)

    monkeypatch.setattr(socket.socket, "connect", guarded)


@pytest.fixture(scope="session")
def dev_records():
    """Five tasks, one of each type, with their replay tapes: status, bill, ticket, file, refund."""
    return build_set(11, 5, "dev")


def write_task(run_dir: Path, rec: dict) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "task.json"
    path.write_text(json.dumps(rec))
    return path
