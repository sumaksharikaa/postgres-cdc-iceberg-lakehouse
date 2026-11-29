# Postgres CDC → Apache Iceberg lakehouse

Change data capture from an OLTP Postgres database into Apache Iceberg tables. It reads the
database's own replication stream (logical decoding, `pgoutput`) and keeps a lakehouse copy in
sync **exactly once**, through schema changes, deletes, rollbacks and crashes. You can query
the lake as of any earlier point in time.

[![CI](https://github.com/sumaksharikaa/postgres-cdc-iceberg-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/sumaksharikaa/postgres-cdc-iceberg-lakehouse/actions/workflows/ci.yml)

CI runs the full scenario against a real Postgres 16 server.

## Architecture

```mermaid
flowchart LR
    subgraph Postgres 16
        T[(customers · products<br/>orders · order_items)]
        W[WAL]
        S[replication slot<br/>+ publication]
    end
    T --> W --> S
    S -->|1. snapshot at the<br/>slot's consistent point| C[capture]
    S -->|2. pgoutput stream| C
    C -->|whole transactions,<br/>Debezium-style envelopes| L[(change log<br/>batch files)]
    C -.->|flush feedback only<br/>after the file is on disk| S
    L --> A[apply<br/>collapse per key →<br/>delete + append]
    A --> I[(Iceberg tables<br/>+ watermark in<br/>snapshot metadata)]
    A --> H[(Iceberg *_changes<br/>full history)]
    I --> Q[DuckDB<br/>time travel · analytics]
    H --> Q
    I --> R[reconcile<br/>row by row vs source]
```

## What it demonstrates

| Area | How |
| --- | --- |
| Log-based CDC | A decoder for Postgres's `pgoutput` binary protocol (Begin / Relation / Insert / Update / Delete / Truncate / Commit) |
| Consistent initial load | `CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT`, then the copy runs inside that exact snapshot, so the snapshot and the stream meet with no gap and no overlap |
| Exactly-once into the lake | Each table's last applied commit LSN is stored in the Iceberg snapshot it commits, so data and position are one atomic commit. Replays and retries are no-ops |
| At-least-once out of the source | The slot is only told to release WAL after a batch file is fsync'd, so a capture crash replays the batch and never loses it |
| MERGE on Iceberg | Changes are collapsed to the final state per key (last write wins in commit order), then one transaction deletes the touched keys and appends the survivors (copy-on-write) |
| Hard CDC cases | Rollbacks (never emitted), cascading deletes, primary-key changes, unchanged TOAST values, `REPLICA IDENTITY FULL` vs default, `TRUNCATE` |
| Schema evolution | A new source column becomes a new Iceberg column without a rewrite. Dropped columns stay for history |
| Time travel | Query any table as of an earlier snapshot. The e2e proves the lake as of phase 1 is identical, row for row, to what Postgres held then |
| History / SCD2 | Every change lands in an append-only `*_changes` table, and DuckDB rebuilds customer history (valid_from / valid_to) from it |
| Partitioning | `orders` is partitioned by `day(created_at)` with Iceberg's hidden partitioning |
| Maintenance | Small-file compaction and snapshot expiry, both preserving the CDC watermark |
| Reconciliation | Row-by-row source-vs-lake comparison with fingerprints. Exits non-zero on any mismatch |

## The scenario (`scripts/run_e2e.py`, and in CI)

An online store's orders system runs two phases of real transactions against Postgres.

| Phase | Reaches the lake through | Includes |
| --- | --- | --- |
| 1 | Initial snapshot | 366 customers, 120 products, 1,500 transactions: orders placed, paid, shipped, delivered, cancelled, price changes, customer moves |
| 2 | Replication stream | `ADD COLUMN` + backfill, a rolled-back transaction, GDPR erasure of 3 customers (cascading to orders and order lines), a category-wide price increase in one transaction, a primary-key update, price changes that leave a 6 KB TOASTed column untouched, ~1,000 more transactions |

```
phase 2 (replication stream)
  [ok] lake matches source: True
    customers: 428 rows, 0 mismatched, 0 missing, 0 extra
    products: 120 rows, 0 mismatched, 0 missing, 0 extra
    orders: 1352 rows, 0 mismatched, 0 missing, 0 extra
    order_items: 3152 rows, 0 mismatched, 0 missing, 0 extra
  [ok] schema change reached the lake: True
  [ok] rolled-back insert never landed: False
  [ok] cascaded order deletes applied: 0
  [ok] primary-key change applied: 1
  [ok] unchanged-TOAST updates exercised and filled: True
time travel
  [ok] orders as of phase 1 == source at phase 1: True   (and the other 3 tables)
failure handling
  [ok] re-running apply changes nothing: 0
  [ok] replayed change-log batch is ignored: 0
maintenance
  [ok] every table over the threshold ended with fewer files: True
  [ok] watermarks kept through compaction: {...}
  [ok] lake still matches after maintenance: True
ALL EXPECTATIONS MET
```

## Run it

You need Python 3.11+ and Docker (for Postgres).

```bash
make install
make up          # Postgres 16, wal_level=logical
make test        # 16 tests: protocol decoder, merge logic, Iceberg apply, live capture
make e2e         # the full scenario above, about 10 seconds
make demo        # the same steps one by one: capture, apply, reconcile, maintain, analytics
```

## Design notes

- **Why a change log between capture and apply?** It decouples the source from the lake, the way Kafka does in a Debezium deployment. The source only holds WAL until a batch is durable, and the lake can be rebuilt by replaying the log. The event envelope (`op`, `before`, `after`, `source.lsn`) is Debezium-shaped, so the apply side doesn't care which produced it.
- **Why store the watermark in Iceberg itself?** If the position lived in a separate file, a crash between "commit data" and "save position" would double-apply or skip a batch. Writing it into the snapshot summary of the same commit makes them one atomic step.
- **Copy-on-write vs merge-on-read.** This pipeline rewrites affected files on each batch (copy-on-write), which keeps reads fast and simple. For very high update rates, merge-on-read (equality/position delete files, compacted later) trades read cost for cheaper writes.
- **Why backfill after `ADD COLUMN`?** `ALTER TABLE … ADD COLUMN … DEFAULT x` fills existing rows without emitting any row changes, so no CDC tool would see them. The safe migration is to add a nullable column, then backfill it with `UPDATE`s.
- **TOAST.** Postgres doesn't re-send a large value that an update didn't touch. With `REPLICA IDENTITY FULL` (customers) the old row supplies it. Otherwise (products) apply fills it from the current lake row.
- **Limits.** Each table commits on its own, so a multi-table transaction becomes visible table by table. Composite primary keys aren't handled yet.
- **At scale,** the same design maps to Debezium → Kafka → Spark or Flink with an Iceberg REST catalog. Here it runs in-process with a local SQL catalog, so it needs nothing but Postgres.

## Layout

```
src/cdc_lake/
  pgoutput.py      pgoutput protocol decoder
  capture.py       slot + publication, consistent snapshot, streaming, change-log batches
  pgtypes.py       Postgres ↔ JSON ↔ Iceberg types
  apply.py         collapse, MERGE into Iceberg, watermark, schema evolution, *_changes history
  maintenance.py   compaction and snapshot expiry
  reconcile.py     source vs lake, row by row, with fingerprints
  analytics.py     DuckDB: revenue, time travel, SCD2 history from CDC
  workload.py      the OLTP source and its traffic
scripts/run_e2e.py  the two-phase scenario with assertions
tests/              decoder, merge and apply unit tests; live capture test (needs PG_DSN)
```

All data is synthetic.
