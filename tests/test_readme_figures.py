"""Every result figure that is a count or a rate in the README's prose is derived here from the recorded results files.

`test_readme.py` checks the tables. This file checks the sentences: each phrase below is built from the files in
`results/` and `data/`, and must appear in the README. Whatever number is left in the prose after those phrases are
removed must be one of a short list of figures that are not results (a date, a version, a count of tasks per type, a
position in a list). A figure that cannot be derived from the recorded files does not belong in the prose.
"""

from collections import Counter
import json
from pathlib import Path
import re

from durable_agent_run.cli import SETS
from durable_agent_run.journal import APPROVAL_TTL_S
from durable_agent_run.tasks import oracle_rows, read_set
from durable_agent_run.tools import TOOLS
from durable_agent_run.worker import EXIT_PARKED

ROOT = Path(__file__).resolve().parent.parent
RES = ROOT / "results"


def load(name):
    return json.loads((RES / name).read_text())


def prose():
    s = (ROOT / "README.md").read_text()
    s = re.sub(r"<!-- table .*?<!-- /table -->", " ", s, flags=re.S)
    s = re.sub(r"```.*?```", " ", s, flags=re.S)
    s = re.sub(r"^\|.*$", " ", s, flags=re.M)  # the table of kill positions (not generated from the results files)
    s = re.sub(r"[*`]", "", s)
    return re.sub(r"\s+", " ", s)


site, inflight, legacy, timed = (load(n) for n in ("replay_site.json", "replay_inflight.json", "replay_inflight_legacy_mailer.json", "replay_timed.json"))
claude, gpt = load("live_claude_haiku_5_5.json"), load("live_gpt_oss_20b.json")
earlier_gpt = load("earlier_live_runs/live_gpt_oss_20b.json")
wording_v1 = load("superseded_wording_v1/live_claude_haiku_5_5.json")
old_timed = load("superseded_finish_row_bug/replay_timed.json")
TASKS = read_set(ROOT / "data" / "eval_tasks.jsonl")


def S(d, impl, mode):
    return d["impls"][impl][mode]["summary"]


def runs(d, impl, mode):
    return d["impls"][impl][mode]["runs"]


def planned(d, impl, mode):
    return sum(len(r["plan"]) for r in runs(d, impl, mode))


def codes(d, impl):
    return Counter(c for r in runs(d, impl, "site") for c in r["returncodes"])


KEYF = {(t.service, t.kind): t.key_fields for t in TOOLS.values()}
KEYF[("approvals", "request")] = ("order_id", "amount_cents")
TASK = {r["task"]["task_id"]: r["task"] for r in TASKS}


def misses(d, impl, mode):
    """(misses that lack an effect the task asked for, misses that only add an unrequested one)"""
    lack = extra = 0
    for r in runs(d, impl, mode):
        if r["correct"]:
            continue
        got = Counter()
        for service, kind, payload, n in r.get("ledger", []):
            body = json.loads(payload)
            got[(service, kind, json.dumps({f: body.get(f) for f in KEYF.get((service, kind), ())}, sort_keys=True, separators=(",", ":")))] += n
        want = Counter(oracle_rows(TASK[r["run_id"]]))
        if sum((want - got).values()):
            lack += 1
        else:
            extra += 1
    return lack, extra


def phrases():
    j, n, b, t = (S(site, i, "site") for i in ("journal", "naive", "restart-keyed", "temporal"))
    jn, nn = S(site, "journal", "none"), S(site, "naive", "none")
    kinds = Counter()
    for r in runs(site, "naive", "site"):
        for row in r.get("ledger", []):
            if row[3] > 1:
                kinds[row[0] + "/" + row[1]] += row[3] - 1
    per_type = Counter(x["task"]["type"] for x in TASKS)
    (per,) = set(per_type.values())
    tj, ta, tt, tb = (S(timed, i, "timed") for i in ("journal", "naive", "temporal", "restart-keyed"))
    old_j = S(old_timed, "journal", "timed")
    cj, cjn, ca, cb = S(claude, "journal", "site"), S(claude, "journal", "none"), S(claude, "naive", "site"), S(claude, "restart-keyed", "site")
    gj, gjn, gb = S(gpt, "journal", "site"), S(gpt, "journal", "none"), S(gpt, "restart-keyed", "site")
    lack_n, extra_n = misses(gpt, "journal", "none")
    lack_k, extra_k = misses(gpt, "journal", "site")
    refund_tasks = per_type["refund_with_approval"]
    parks = sum(r["parks"] for r in runs(site, "journal", "site"))
    c, ct = codes(site, "journal"), codes(site, "temporal")
    eg = S(earlier_gpt, "journal", "none"), S(earlier_gpt, "journal", "site")
    ec = load("earlier_live_runs/live_claude_haiku_5_5.json")
    ecj = S(ec, "journal", "none")["correct"], S(ec, "journal", "site")["correct"]
    lat_ms = round(site["meta"]["chunk_ms"] * 6)  # a replayed reply is streamed in six chunks
    assert 15 <= lat_ms <= 25
    eval_5 = next(r for r in runs(gpt, "journal", "none") if r["run_id"] == "eval-0005")
    assert all(r["returncodes"][-1] == 1 for r in old_timed["impls"]["journal"]["timed"]["runs"] if not r["correct"])
    live_n = claude["meta"]["runs"]
    assert live_n == gpt["meta"]["runs"] == wording_v1["meta"]["runs"]
    dev_n, eval_n = SETS["dev"][1], SETS["eval"][1]
    assert eval_n == len(TASKS) and dev_n == len(read_set(ROOT / "data" / "dev_tasks.jsonl"))
    boot, fired = tj["kills_by_site"]["boot"], tj["kills_fired"]

    def rerun(d):  # the rows of the journal and the two baselines (the ones run again), no kills and killed
        return sum(len(v["runs"]) for i, m in d["impls"].items() if i != "temporal" for v in m.values())

    return [
        f"replay_site.json ({rerun(site):,} runs), replay_inflight.json ({rerun(inflight):,} runs) and replay_inflight_legacy_mailer.json "
        f"(the journal and baseline B only, {rerun(legacy):,} runs)",
        f"the same runs, {rerun(site) + rerun(inflight) + rerun(legacy):,} in all, kill by kill",
        f"data/dev_tasks.jsonl ({dev_n} tasks, seed {SETS['dev'][0]})",
        f"data/eval_tasks.jsonl ({eval_n} tasks, seed {SETS['eval'][0]})",
        f"Only the {dev_n} development tasks",
        f"a first live run on {live_n} held-out tasks",
        f"tables are {live_n} tasks per model",
        "exited with code 1",
        f"So {tj['correct']} of {tj['runs']} here is not {tj['runs']} random-time kills",
        f"; {boot} of the journal's {fired} fired kills)",
        f"{len(TASKS)} tasks of five types ({per} each)",
        f"{refund_tasks} refund tasks",
        f"{parks} runs that wait for an approval",
        f"30 of the {len(TASKS)} tasks",
        f"{len(TASKS)}-run harness",
        f"journal.py, {len((ROOT / 'src/durable_agent_run/journal.py').read_text().splitlines())} lines",
        f"the deadline ({APPROVAL_TTL_S // 3600} simulated hours)",
        f"exits with code {EXIT_PARKED}",
        f"(exit code {EXIT_PARKED})",
        # live: reruns and wording
        f"the gpt-oss:20b journal rows were {eg[0]['correct']} and {eg[1]['correct']} of 30 in that first run and are {gjn['correct']} and {gj['correct']} in the one reported",
        f"(16 of 30 for the journal with no kills" if S(wording_v1, "journal", "none")["correct"] == 16 else "WORDING-V1-CHANGED",
        # failure analysis, replay
        f"Every planned kill fired ({planned(site, 'journal', 'site')} for the journal and both baselines, {planned(site, 'temporal', 'site')} for Temporal)",
        f"exit code -9 (SIGKILL) {c[-9]} times, {EXIT_PARKED} (parked for approval) {c[EXIT_PARKED]} times and 0 for each of the {c[0]} finished runs",
        f"-9 {ct[-9]} times and -15 (stopped by the harness, once at each approval and once at the end) {ct[-15]} times",
        f"fails {300 - n['correct']} runs",
        f"The {n['duplicate_effects']} duplicate effects are {kinds['messages/send']} messages, {kinds['approvals/request']} approval requests (a person asked twice), "
        f"{kinds['payments/charge']} charges, {kinds['payments/refund']} refunds, {kinds['files/write']} files and {kinds['tickets/create']} tickets",
        f"All {n['correct']} runs it got right",
        f"the service recognised {b['dedupe_hits']} repeated calls",
        f"spends {b['extra_model_calls']:,} repeated model calls against the journal's {j['extra_model_calls']}",
        f"({b['resume_ms_median']:,.0f} against {j['resume_ms_median']:,.0f} ms here, where a replayed model call costs about 20 ms",
        f"The median restart is {t['resume_ms_median'] / 1000:.1f} seconds, against {j['resume_ms_median']:,.0f} ms for the journal",
        f"The median killed run takes {t['wall_s_median']:.1f} seconds against {b['wall_s_median']:.1f} for baseline B",
        f"Median run time with no kills is {jn['wall_s_median']:.2f} seconds against {nn['wall_s_median']:.2f} for baseline A",
        f"({S(legacy, 'journal', 'site')['duplicate_effects']} duplicate messages for the journal, {S(legacy, 'temporal', 'site')['duplicate_effects']} for Temporal)",
        f"in all {S(legacy, 'journal', 'site')['runs']} runs for both",
        # timed
        f"{tj['kills_by_site']['boot']} of the journal's {tj['kills_fired']} fired kills ({tj['kills_by_site']['boot'] / tj['kills_fired']:.0%}), "
        f"{tt['kills_by_site']['boot']} of Temporal's {tt['kills_fired']}, {ta['kills_by_site']['boot']} of baseline A's {ta['kills_fired']} and "
        f"{tb['kills_by_site']['boot']} of baseline B's {tb['kills_fired']}",
        f"{planned(timed, 'journal', 'timed') - tj['kills_fired']} of the journal's {planned(timed, 'journal', 'timed')} planned",
        f"({planned(timed, 'journal', 'timed') - tj['kills_fired']} of the journal's {planned(timed, 'journal', 'timed')} planned kills never fired)",
        f"{old_j['runs'] - old_j['correct']} of {old_j['runs']} journal runs",
        f"journal {old_j['correct']} of {old_j['runs']} correct",
        f"the journal and Temporal are {tj['correct']} of 300 and {tt['correct']} of 300",
        f"baseline A is correct in {ta['correct']} runs",
        # live failure analysis
        f"0 in {planned(claude, 'journal', 'site')} planned kills per model; {cj['kills_fired']} of Claude's and {gj['kills_fired']} of gpt-oss:20b's planned kills fired",
        f"{cjn['correct']} of 30 correct with no kills and {cj['correct']} with kills",
        f"{ecj[0]} and {ecj[1]} of 30",
        f"{gjn['correct']} of 30 correct with no kills and {gj['correct']} with kills",
        f"{lack_n} of the {30 - gjn['correct']} misses lack an effect the task asked for",
        f"{extra_n} did everything asked and added an unrequested file",
        f"{lack_k} of the {30 - gj['correct']} misses lacks an effect and {extra_k} adds an unrequested one",
        f"{eg[0]['correct']} of 30 with no kills and {eg[1]['correct']} with kills",
        f"{cb['key_conflicts']} times for Claude, {gb['key_conflicts']} for gpt-oss:20b",
        f"({cb['missing_effects']} and {gb['missing_effects']} missing effects)",
        f"({cb['duplicate_effects']} and {gb['duplicate_effects']} duplicate effects)",
        f"{ca['duplicate_effects']} duplicate effects in {ca['runs_with_duplicates']} of 30 runs and re-spends {ca['tokens_respent']:,} tokens; the journal re-spends {cj['tokens_respent']:,}",
        f"the final answer reads \"{eval_5['final'][:56]}",
    ]


# numbers that are not results: dates, versions, list positions, settings and counts of things in the code
NOT_RESULTS = [
    r"\d{4}-\d{2}-\d{2}",  # dates
    r"\d+\.\d+\.\d+|\d+\.\d+",  # versions, 3.0-style handled by phrases above
    r"seed \d+", r"temperature 0", r"seed 7",
    r"\(1\) |\(2\) |\(3\) |\(4\) ",  # steps of the journal's tool call
    r"1 to 3", r"2 to 5", r"rows 2 to 5",
    r"2 second", r"24 hour", r"six simulated hours",
    r"implementation [12]", r"Implementation [12]",
    r"1 to 3 kills", r"five types", r"three ways", r"three faults|four faults|four fixes", r"three times",
    r"\b300-run\b", r"Faults 2 to 4", r"(?<=\s)[1-4]\. (?=[A-Z`])", r"results/[\w./-]+", r"data/[\w./-]+", r"eval-\d{4}", r"cust-\d+", r"gpt-oss:?\d*b?", r"claude-haiku-5-5",
    r"SHA-256", r"sha256", r"0-9a-f", r"g-v", r"0 is g", r"f is v", r"\b[0-9a-f]{8,64}\b", r"021a8876|cab19f93",
    r"'ghijklmnopqrstuv', '0123456789abcdef'",
    r"characters / 4", r"in the table above",
    r"\b0 for each of the\b", r"\b0 in\b", r"\b0 times\b", r"\b75 \(parked",
    r"f\"\{seed\}:\{run\}:\{family\}\"",
    r"Python 3\b", r"\b3\.1[0-4]\b",
    r"tests of", r"\b300 runs\b", r"\b300 of 300\b",
    r"-9 \(SIGKILL\)", r"-15", r"-9\b", r"\b60 each\b",
    r"\bone\b",
]


def test_every_derived_phrase_is_in_the_readme():
    text = prose()
    missing = [p for p in phrases() if p not in text]
    assert not missing, missing


def test_no_other_result_figure_is_left_in_the_prose():
    text = prose()
    for p in phrases():
        text = text.replace(p, " ")
    for pat in NOT_RESULTS:
        text = re.sub(pat, " ", text)
    left = [text[max(0, m.start() - 40): m.end() + 25] for m in re.finditer(r"\d[\d,]*", text)]
    assert not left, left


def test_the_settings_the_prose_names_are_the_ones_in_the_code():
    assert "HEARTBEAT = timedelta(seconds=2)" in (ROOT / "src/durable_agent_run/temporal_workflow.py").read_text()
    assert "APPROVAL_TIMEOUT_S = 24 * 3600" in (ROOT / "src/durable_agent_run/temporal_impl.py").read_text()
    assert APPROVAL_TTL_S == 24 * 3600
