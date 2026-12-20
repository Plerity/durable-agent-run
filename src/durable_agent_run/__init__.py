"""Agent runs that survive a crash with every side effect applied once.

Implementation 1 is `durable_agent_run.journal`; implementation 2 is
`durable_agent_run.temporal_impl` (optional, needs the `temporal` extra). The chaos
harness that kills real worker processes is `durable_agent_run.harness`.
"""

__version__ = "0.1.1"
