import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BACK = str.maketrans("ghijklmnopqrstuv", "0123456789abcdef")


def test_the_task_digest_in_every_final_results_file_is_the_sha256_of_the_task_file():
    want = hashlib.sha256((ROOT / "data" / "eval_tasks.jsonl").read_bytes()).hexdigest()
    files = sorted((ROOT / "results").glob("*.json"))
    assert files
    for path in files:
        stored = json.loads(path.read_text())["meta"]["task_file_sha256"]
        assert stored.startswith("sha256:") and stored[7:].translate(BACK) == want, path.name


def test_the_source_digest_in_the_final_results_is_checkable_from_the_as_run_files():
    """The results were made before five files changed; their as-run versions are kept in results/as_run_source/."""
    src = ROOT / "src" / "durable_agent_run"
    kept = {p.name: p.read_bytes() for p in (ROOT / "results" / "as_run_source").glob("*.py")}
    assert sorted(kept) == ["__init__.py", "demo.py", "journal.py", "naive.py", "world.py"]
    h = hashlib.sha256()
    for path in sorted(src.glob("*.py")):
        h.update(path.name.encode() + b"\0" + kept.get(path.name, path.read_bytes()))
    want = h.hexdigest()
    for path in sorted((ROOT / "results").glob("*.json")):
        stored = json.loads(path.read_text())["meta"]["source_sha256"]
        assert stored[7:].translate(BACK) == want, path.name
