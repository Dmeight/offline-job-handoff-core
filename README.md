# Offline Job Handoff Core

Keep a small job queue on disk when a worker loses power or connectivity. When the worker returns, it can recover a committed checkpoint and reclaim an expired lease without accepting a stale completion. This is a Python toolkit for building that behavior, not a hosted service or remote shell.

**Status: early open-source release candidate (RC2), licensed under [Apache-2.0](LICENSE).**

## Quick start

Use CPython 3.11+ with SQLite support. No pip installation, app account, GitHub token or internet is needed for the core.

```sh
python -B demo_recovery.py
python -B -m unittest discover -v
```

On Windows, replace `python` with `py -3` if needed. The example starts a child, commits a checkpoint and abruptly exits the child. A second process session reconstructs state using the same SQLite file. The lease clock is advanced in the demo; this is not a wall-clock outage. Expected final line: `result: 1 completion, 0 extra claims, SQLite integrity OK`.

## Integrate

- `queue_core.Queue`: one authoritative SQLite DB, stable job IDs, dependency gates, leases, retries, checkpoints and a durable event journal. Use a local disk and one owner for the database. A worker handles only a known typed operation; no command is accepted from a job envelope.
- `handoff`: validates a versioned artifact contract against expected metadata and stores which requests were accepted. It neither downloads nor renders files. Use an authenticated confidential transport; signing does not encrypt metadata or establish operator consent.
- `demo_recovery.py`: runnable reference for a recovery path with synthetic data and no side effects.

Checkpoint the smallest deterministic unit of work. Do not retry an unknown external effect automatically. The system fences queue completion, not all actions a worker might take outside SQLite. Application handlers must be safe to repeat or have their own reconciliation.

Read [architecture](ARCHITECTURE.md), [independent test](INDEPENDENT-TEST.md), [security](SECURITY.md), [contributing](CONTRIBUTING.md) and [roadmap](ROADMAP.md). Private hardware integration, connector credentials, worker installers, media and deployment state are intentionally not part of this tree.

## Inspect a local queue

```sh
python -B queue_cli.py --db sample.sqlite init
python -B queue_cli.py --db sample.sqlite enqueue demo-job
python -B queue_cli.py --db sample.sqlite status demo-job
python -B queue_cli.py --db sample.sqlite list
```

The CLI records a verification job without running it. The claim API treats
`kinds=None` as unrestricted and `kinds=[]` as a deny-all allowlist.

## Use case

For local workloads such as media rendering on computers with intermittent power, persist work at deterministic checkpoints instead of repeating every completed step after a worker stops. This repository publishes only the reusable core; it does not establish physical power-loss tolerance or exactly-once external effects.
