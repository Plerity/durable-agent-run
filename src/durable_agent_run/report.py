"""Turn results files into the tables printed in the README and by `demo`.

The README holds blocks between `<!-- table FILE KIND -->` and `<!-- /table -->`.
`fill_readme` rewrites each block from the named results file, and a test checks
that the committed README equals what it would write: no table is typed by hand.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
from typing import Any, Callable, Dict, List, Optional

LABELS = {
    "naive": "baseline A: restart from the start, no keys",
    "restart-keyed": "baseline B: restart from the start, keyed calls",
    "journal": "implementation 1: SQLite journal",
    "temporal": "implementation 2: Temporal",
}
ORDER = ("naive", "restart-keyed", "journal", "temporal")


def _ms(v: Optional[float]) -> str:
    return "-" if v is None else f"{v:,.0f}"


def _lat(s: Dict[str, Any]) -> str:
    return f"{_ms(s['resume_ms_median'])} / {_ms(s['resume_ms_p95'])}" if s["resume_samples"] else "-"


def _impls(result: Dict[str, Any]) -> List[str]:
    return [i for i in ORDER if i in result["impls"]]


HEADER = (
    "| Implementation | Runs with the correct final world | Duplicate effects | Missing effects | Kills fired | "
    "Model calls repeated | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |\n"
    "|---|---|---|---|---|---|---|---|---|"
)


def _row(label: str, s: Dict[str, Any]) -> str:
    dup = f"{s['duplicate_effects']} ({s['runs_with_duplicates']} runs)"
    return (
        f"| {label} | {s['correct']} / {s['runs']} | {dup} | {s['missing_effects']} | {s['kills_fired']} | "
        f"{s['extra_model_calls']} | {s['tokens_respent']:,} | {_lat(s)} | {s['wall_s_median']:.2f} |"
    )


def table(result: Dict[str, Any], mode: str = "site", include_no_kill: bool = True) -> str:
    lines: List[str] = [HEADER]
    impls = _impls(result)
    if include_no_kill:
        lines += [_row(f"{LABELS[i]}, no kills", result["impls"][i]["none"]["summary"]) for i in impls if "none" in result["impls"][i]]
    lines += [_row(f"{LABELS[i]}, killed", result["impls"][i][mode]["summary"]) for i in impls if mode in result["impls"][i]]
    return "\n".join(lines)


def short_table(result: Dict[str, Any], mode: str = "site") -> str:
    """Five columns, narrow enough for a terminal recording."""
    lines = ["| Implementation | Correct | Duplicate effects | Model calls repeated | Restart, ms (median) |", "|---|---|---|---|---|"]
    for i in _impls(result):
        if mode in result["impls"][i]:
            s = result["impls"][i][mode]["summary"]
            lines.append(f"| {LABELS[i]} | {s['correct']} / {s['runs']} | {s['duplicate_effects']} | {s['extra_model_calls']} | {_ms(s['resume_ms_median'])} |")
    return "\n".join(lines)


def legacy_table(result: Dict[str, Any]) -> str:
    lines = [
        "| Implementation, message service ignores keys | Runs with the correct final world | Duplicate messages | "
        "Kills that landed after the message was applied | Runs where the count matched that prediction |",
        "|---|---|---|---|---|",
    ]
    for i in _impls(result):
        blk = result["impls"][i]
        for mode in ("none", "site"):
            if mode not in blk:
                continue
            s = blk[mode]["summary"]
            pred, match = s.get("predicted_duplicates"), s.get("runs_matching_prediction")
            pred_cell = "-" if pred is None else str(pred)
            match_cell = "-" if match is None else "{} / {}".format(match, s["runs"])
            when = "no kills" if mode == "none" else "killed"
            lines.append(f"| {LABELS[i]}, {when} | {s['correct']} / {s['runs']} | {s['duplicate_effects']} | {pred_cell} | {match_cell} |")
    return "\n".join(lines)


def sites_table(result: Dict[str, Any]) -> str:
    impls = [i for i in ("journal", "temporal") if i in result["impls"]]
    sites = sorted({s for i in impls for s in result["impls"][i]["site"]["summary"]["kills_by_site"]})
    lines = ["| Where the kill landed | " + " | ".join(LABELS[i] for i in impls) + " |", "|---|" + "---|" * len(impls)]
    for site in sites:
        cells = [str(result["impls"][i]["site"]["summary"]["kills_by_site"].get(site, 0)) for i in impls]
        lines.append(f"| `{site}` | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def timed_table(result: Dict[str, Any]) -> str:
    return table(result, "timed", include_no_kill=False)


def live_table(result: Dict[str, Any]) -> str:
    lines = [
        "| Implementation | Runs matching the task's expected effects | Duplicate effects | Missing effects | Calls refused: key reused, new payload | "
        "Kills fired | Model calls repeated | Tokens spent (all calls) | Tokens re-spent | Restart to first new step, ms (median / p95) | Median run time, s |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for i in _impls(result):
        for mode in ("none", "site"):
            s = result["impls"][i][mode]["summary"]
            dup = f"{s['duplicate_effects']} ({s['runs_with_duplicates']} runs)"
            when = "no kills" if mode == "none" else "killed"
            lines.append(
                f"| {LABELS[i]}, {when} | {s['correct']} / {s['runs']} | {dup} | {s['missing_effects']} | {s['key_conflicts']} | {s['kills_fired']} | "
                f"{s['extra_model_calls']} | {s['tokens_spent']:,} | {s['tokens_respent']:,} | {_lat(s)} | {s['wall_s_median']:.2f} |"
            )
    return "\n".join(lines)


KINDS: Dict[str, Callable[[Dict[str, Any]], str]] = {
    "site": lambda r: table(r, "site"),
    "legacy": legacy_table,
    "sites": sites_table,
    "timed": timed_table,
    "live": live_table,
}

BLOCK = re.compile(r"(<!-- table (\S+) (\w+) -->\n)(.*?)(<!-- /table -->)", re.S)


def fill_readme(text: str, root: Path) -> str:
    """Rewrite every marked block from its results file."""

    def one(m: "re.Match[str]") -> str:
        result = load(root / m.group(2))
        return m.group(1) + KINDS[m.group(3)](result) + "\n" + m.group(5)

    return BLOCK.sub(one, text)


def load(path: Path) -> Dict[str, Any]:
    data: Dict[str, Any] = json.loads(path.read_text())
    return data
