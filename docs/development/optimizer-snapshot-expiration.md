# Optimizer Snapshot Expiration

The optimizer runs snapshot expiration (SE) on a table when its snapshot list says there is work,
and only then. Every removable snapshot, branch or tag is removed within a deadline of at most 72
hours after it becomes removable. A table with nothing to remove never runs.

## How a Table Is Covered

1. **Each commit.** The catalog assesses the committed snapshot list: is anything removable now,
   since when, and when will the next item become removable if the table does not change. The
   optimizer stores the newest assessment per table and evaluates the table at once.
2. **Due-time pass.** The analyzer app with `analyzer.pass=SNAPSHOT_EXPIRATION_DUE` evaluates every
   table whose work is removable or whose due time has passed, so a table that stops changing still
   runs when its old snapshots age out.
3. **Daily reconciliation.** The scheduler app with
   `scheduler.pass=SNAPSHOT_EXPIRATION_RECONCILIATION` launches one
   `SNAPSHOT_EXPIRATION_RECONCILIATION` job per reconciled database. The job lists every table from
   the catalog, reassesses it from its metadata and reports it, so tables that never commit and lost
   notifications are covered within a day. It logs and counts each table that is past the deadline,
   at risk, unreadable, or holding deleted data that no expiration rule will remove without a new
   commit.

The scheduler packs due tables by current data size into `SNAPSHOT_EXPIRATION_BATCH` jobs that
launch under one account. Each job reassesses its tables first and skips those with nothing to
remove.

## Knobs

| Property | Default | Meaning |
|----------|---------|---------|
| `analyzer.snapshot-expiration.enabled` | `false` | Turns on the SE analyzer (service and analyzer app). |
| `snapshot-expiration.owned-databases` | empty | Databases the optimizer runs SE for, or `*`. |
| `snapshot-expiration.deadline-hours` | `72` | Longest removable work may remain; at most 72. |
| `snapshot-expiration.warning-hours` | `48` | After this, the waits below give way and the table is logged as at risk. |
| `snapshot-expiration.min-interval-minutes` | `60` | Wait after a success before the next run on a table. |
| `snapshot-expiration.failure-retry-minutes` | `60` | Wait after a failure, or after a success that left due work. |
| `snapshot-expiration.failure-backoff-max-hours` | `6` | Ceiling on the failure backoff. |
| `snapshot-expiration.stale-timeout-hours` | `12` | An attempt with no outcome after this is presumed lost and retried. |
| `optimizer.scheduler.snapshot-expiration.enabled` | `false` | Registers SE with the scheduler. |
| `optimizer.scheduler.snapshot-expiration.max-terabytes-per-bin` | `10` | Size cap per job; a table at or above it, or of unknown size, runs alone. |
| `optimizer.scheduler.snapshot-expiration.max-tables-per-bin` | `50` | Table cap per job. |
| `optimizer.scheduler.snapshot-expiration.launch-account` | empty | Account every SE job launches under; required when enabled. |
| `optimizer.scheduler.snapshot-expiration.reconciled-databases` | empty | Databases the daily reconciliation reads: owned plus shadow, or `*`. |

The analyzer refuses to start with knobs that cannot meet the deadline. The catalog publishes every
table's commits only when the deployment constructs `CommitStatsPublishOperation` with
`publishAllTables`.

## Moving a Database to the Optimizer

1. **Shadow.** Add the database to `reconciled-databases` only. The daily reconciliation audits it
   while the legacy scheduler keeps running SE on it.
2. **Switch.** Add the database to `owned-databases` and exclude it from the legacy scheduler's SE
   run (its `--databaseFilter`). The first runs drain any backlog the audit found.
3. **Rollback.** Remove the database from `owned-databases` and the legacy exclusion, then run the
   legacy SE job for it rather than waiting for its next scheduled run.
