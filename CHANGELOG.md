# Changelog

## 0.1.2

README only: new opening lines at the top say what the repository is for, who would use it and its headline result, using only figures the README already gives. The code, the data, the results and the version string inside the package are unchanged.

## 0.1.1

A test fix; the library, the harness, the data and every result are unchanged (the results files still record
`package_version` 0.1.0, the version that produced them). The standard-library-only test judged every module loaded in
the interpreter, so on Ubuntu's own Python 3.14, which loads a `sitecustomize` start-up hook, it failed; it now judges
only the modules that importing the library adds, and still fails if the library itself imports a package from outside
the standard library.

The version string in `__init__.py` is the one source change. Its as-run copy (0.1.0) joins the other four in
`results/as_run_source/`, so the source digest stored in every results file is still checked exactly. A fresh run on
0.1.1 records `package_version` 0.1.1 and the new source digest.

## 0.1.0

First release.

* One small tool-using agent loop, run three ways: through a SQLite journal
  (`journal.py`, standard library only), through a Temporal workflow
  (`temporal_impl.py`, optional), and with no journal as two baselines
  (`naive.py`).
* Made-up services with an effects ledger: four honour idempotency keys, one
  (`legacy_mailer`) does not. A simulated clock for approval waits.
* A chaos harness (`harness.py`) that runs each task in worker processes and sends
  SIGKILL to them at planned positions, or at a random time, and restarts them.
* Seeded task sets (`data/`): 30 for development, 300 held out for evaluation, each
  with the recorded replies of a rule-based policy.
* `durable-agent-run demo --replay`, `chaos`, `generate`, `report`.
