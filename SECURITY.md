# Security

## Reporting a problem

Please report a suspected vulnerability privately, through this repository's
"Report a vulnerability" button (GitHub private vulnerability reporting), and
not in a public issue.

Never paste a real credential, a real customer record or a private model name
into an issue, a pull request or a report. To show a failure, use made-up data,
as this project's tests do.

## What this project does and does not protect

`durable-agent-run` is a teaching and test harness, not a service to put in front
of users. It makes no claim about hostile input.

* **Processes.** The chaos harness starts worker processes with `subprocess` and
  sends SIGKILL to the processes it started, by process id, never by name or pattern.
  It runs the Python interpreter that runs the harness. `--temporal-bin` runs the
  binary you name.
* **Network.** With recorded model outputs (the default, and the only mode the tests
  use) nothing leaves the machine. `ollama:<name>` sends the conversation to the
  server at `http://localhost:11434` and no credential. `anthropic:<id>` reads
  `ANTHROPIC_API_KEY` from the environment and sends it, with the conversation,
  only to `https://api.anthropic.com`. The key is never written to a file or an
  event line. `urllib` honours the `<scheme>_proxy` environment variables for the
  Anthropic call; the local Ollama call bypasses proxies.
* **Temporal.** The optional second implementation connects to a development
  server on this machine, which the harness starts on a free port and stops.
  Without `--temporal-bin` the Temporal SDK downloads the development server
  binary from Temporal's release host on first use; give the path of a binary you
  already trust to avoid that.
* **Files.** Each run writes a directory (`journal.db`, `world.db`, `files/`,
  `stderr.log`) under the work directory you choose, default `.dar_work`. The
  journal holds every model reply and every tool argument verbatim. If you point
  the agent at real data, treat that directory as holding it.
* **Idempotency keys** are SHA-256 digests of a run id and a step number. They
  identify a repeat; they are not secrets and not authentication.

## Supported versions

The latest release.
