import json
import subprocess
import sys

from durable_agent_run.cli import main

STDLIB = set(sys.stdlib_module_names) if hasattr(sys, "stdlib_module_names") else None


def test_demo_replay_shows_one_charge_with_the_journal_and_two_without(tmp_path):
    out = subprocess.run(
        [sys.executable, "-m", "durable_agent_run", "demo", "--replay", "--pace", "0", "--results", str(tmp_path / "none.json")],
        capture_output=True,
        text=True,
        timeout=120,
    ).stdout
    journal_part, naive_part = out.split("== the same run, killed at the same point")
    assert "SIGKILL" in journal_part and "steps 0-2 replayed from the journal" in journal_part
    assert "1 x payments/charge" in journal_part and "2 x payments/charge" not in journal_part
    assert "2 x payments/charge" in naive_part
    assert "in flight at the crash" in journal_part


def test_demo_without_replay_refuses(capsys):
    assert main(["demo"]) == 2
    assert "replay" in capsys.readouterr().err


def test_the_library_imports_nothing_outside_the_standard_library():
    code = (
        # only what importing the library adds: an interpreter's own start-up hooks (Debian's sitecustomize) are not ours
        "import json, sys\n"
        "before = set(sys.modules)\n"
        "import durable_agent_run.journal, durable_agent_run.harness, durable_agent_run.worker, durable_agent_run.cli, durable_agent_run.demo\n"
        "print(json.dumps(sorted({m.split('.')[0] for m in set(sys.modules) - before})))\n"
    )
    loaded = set(json.loads(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout))
    assert "temporalio" not in loaded
    if STDLIB is not None:
        stray = {m for m in loaded if m not in STDLIB and not m.startswith("_") and m != "durable_agent_run"}
        assert not stray, stray


def test_generate_writes_the_task_sets(tmp_path):
    assert main(["generate", "--set", "dev", "--out", str(tmp_path)]) == 0
    assert (tmp_path / "dev_tasks.jsonl").read_text().count("\n") == 30
