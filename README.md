# Relay prototype

Selected C++ source files for Relay, a prototype for migrating in-flight
transactions in a shared-nothing database.

| Path | Implementation |
| --- | --- |
| `benchmarks/migration_manager.*` | Snapshot and delta transfer, cutover, and transaction-state handoff |
| `concurrency_control/row_mvcc2pl.*` | Row versions, snapshots, and concurrency control |
| `system/txn.*` | Transaction state, execution continuation, and commit coordination |
| `system/worker_thread.*` | Worker dispatch and processing of migration messages |
| `system/durable_handoff.*` | Persistent handoff records and recovery |
| `transport/message.*` | Wire formats for snapshots, handoff, and continuations |

The files come from the December 1, 2026 continuous-request YCSB evaluation
source snapshot. Building them requires the remaining prototype modules.

Relay builds on [Deneva](https://github.com/mitdbg/deneva). The upstream
copyright notices are retained in the source, and the Deneva license and
author list are included here.
