from pathlib import Path
import re

from durable_agent_run.report import BLOCK, fill_readme, load

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text()


def test_every_table_in_the_readme_is_what_its_results_file_says():
    assert len(BLOCK.findall(README)) >= 6
    assert fill_readme(README, ROOT) == README


def test_each_results_file_names_its_run_date_and_models():
    for path in sorted((ROOT / "results").glob("*.json")):
        meta = load(path)["meta"]
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", meta["run_date"]), path.name
        assert meta["model"] and meta["task_file_sha256"], path.name


def test_the_readme_dates_and_model_ids_match_the_results_files():
    for path in sorted((ROOT / "results").glob("*.json")):
        meta = load(path)["meta"]
        assert meta["run_date"] in README
    live = [load(p)["meta"]["model"] for p in sorted((ROOT / "results").glob("live_*.json"))]
    assert live
    for model in live:
        assert model.split(":", 1)[1] in README


def test_the_readme_keeps_the_agreed_order():
    heads = re.findall(r"^## (.+)$", README, re.M)
    wanted = ["Results", "What it is", "Quick start", "How the evaluation is scored", "Failure analysis", "What this does not do", "How this was written", "License"]
    positions = [next(i for i, h in enumerate(heads) if h.startswith(w)) for w in wanted]
    assert positions == sorted(positions)
