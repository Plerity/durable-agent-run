from pathlib import Path
import subprocess
import sys

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "one_run.py"


def test_the_example_runs_and_shows_one_charge():
    out = subprocess.run([sys.executable, str(EXAMPLE)], capture_output=True, text=True, timeout=120, check=True).stdout
    assert "worker exit codes: [-9, 0]" in out
    assert "charges recorded: 1" in out
    assert "repeated keys the service recognised: 1" in out
