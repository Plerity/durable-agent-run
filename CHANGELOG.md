# Changelog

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
