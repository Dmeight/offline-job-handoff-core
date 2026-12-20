# Architecture

```mermaid
flowchart LR
    A[Application request] --> B[Validate job ID and typed action]
    B --> C[(Local SQLite queue and checkpoints)]
    C --> D[Lease to known worker]
    D --> E[Allowlisted local handler]
    E --> F[Checkpoint and verify result]
    F --> C
    C --> G[Completion receipt and event log]
    C -. expired lease .-> D
```

Keep the application queue authoritative and the worker replaceable. Never sync a live SQLite database through Git. If you add a transport, send bounded task metadata and receipts only. Keep media and secrets outside it. Verify the request schema and expected artifact manifest before admitting work. An acknowledgement can be lost after submission; use stable IDs and applied-state checks.

Recovery contract: atomic SQLite updates recover to the last committed checkpoint; a valid lease gates completion; a stale lease does not. Database integrity tests are local and do not claim protection from storage corruption or power loss mid-write on all disks. Keep verified backups, separate operator approval from dispatch, and start with an idempotent, read-only workload.
