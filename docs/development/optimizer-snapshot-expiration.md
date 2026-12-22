# Optimizer Snapshot Expiration

The optimizer runs snapshot expiration (SE) on a table when its snapshot list shows deleted data
still reachable through time travel, and only then: a retained snapshot, branch or tag can see rows
that a later delete, overwrite or merge-on-read delete removed. Such an item is expired within a
deadline of at most 72 hours after the table's history policy makes it removable. A table's next
run starts at least 12 hours after its last successful run.

## How a Table Is Covered

1. **Each commit.** The catalog assesses the committed snapshot list: is anything removable now,
   since when, and when will the next item become removable if the table does not change. The
   optimizer stores the newest assessment per table and evaluates the table at once. The catalog
   publishes every commit to a table in the databases the deployment passes to
   `CommitStatsPublishOperation` (`*` for all databases). In other databases it publishes only the
   tables that set `optimizer.commitStatsCollectionEnabled=true`.
2. **Due-time pass.** The analyzer app with `analyzer.pass=SNAPSHOT_EXPIRATION_DUE` evaluates every
   table whose work is removable or whose due time has passed, so a table that stops changing still
   runs when its old snapshots age out.
3. **Daily reconciliation.** The scheduler app with
   `scheduler.pass=SNAPSHOT_EXPIRATION_RECONCILIATION` launches one
   `SNAPSHOT_EXPIRATION_RECONCILIATION` job per reconciled database. The job lists every table from
   the catalog, reassesses it from its metadata and reports it, so tables that never commit and lost
   notifications are covered within a day. It counts every table by category against the analyzer's
   deadline and warning, and logs by name each table that is past the deadline, at risk,
   unreadable, or holding deleted data that no expiration rule will remove without a new commit. A
   table whose report the optimizer did not store is also logged by name and counted as
   `report_failed`.

The scheduler packs due tables by current data size into `SNAPSHOT_EXPIRATION_BATCH` jobs that
launch under one account. Each job reassesses its tables first and skips those with nothing to
remove.

## Knobs

| Property | Default | Meaning |
|----------|---------|---------|
| `analyzer.snapshot-expiration.enabled` | `false` | Turns on the SE analyzer (service and analyzer app). |
| `snapshot-expiration.owned-databases` | empty | Databases the optimizer runs SE for, or `*`. |
| `snapshot-expiration.deadline-hours` | `72` | Longest removable work may remain; at most 72. The scheduler app reads the same `SNAPSHOT_EXPIRATION_DEADLINE_HOURS` variable, and the daily audit counts a table removable longer than this as past the deadline. |
| `snapshot-expiration.warning-hours` | `48` | Once work has been removable this long, the table is logged as at risk and scheduled as soon as any attempt in flight finishes and the minimum interval allows, ignoring the failure backoff. The scheduler app reads the same `SNAPSHOT_EXPIRATION_WARNING_HOURS` variable, and the daily audit counts a table removable longer than this as at risk. |
| `snapshot-expiration.min-interval-hours` | `12` | Minimum time from a table's last successful run to its next run, including a table at risk. |
| `snapshot-expiration.failure-retry-minutes` | `60` | Wait after a failure. |
| `snapshot-expiration.failure-backoff-max-hours` | `6` | Ceiling on the failure backoff. |
| `snapshot-expiration.stale-timeout-hours` | `12` | An attempt with no outcome after this is presumed lost and retried. |
| `optimizer.scheduler.snapshot-expiration.enabled` | `false` | Registers SE with the scheduler. |
| `optimizer.scheduler.snapshot-expiration.max-terabytes-per-bin` | `10` | Size cap per job; a table at or above it, or of unknown size, runs alone. |
| `optimizer.scheduler.snapshot-expiration.max-tables-per-bin` | `50` | Table cap per job. |
| `optimizer.scheduler.snapshot-expiration.launch-account` | empty | Account every SE job launches under, including reconciliation; required when enabled or when `reconciled-databases` lists any database. |
| `optimizer.scheduler.snapshot-expiration.reconciled-databases` | empty | Databases the daily reconciliation reads: owned plus shadow, or `*`. |

The analyzer refuses to start with knobs that cannot meet the deadline.

## What Needs a Human

The optimizer logs these tables by name for a person to look at: a table at risk or past its
deadline, a run that succeeded but left due work, and from the daily audit, every table that is
past the deadline, at risk, unreadable, or holding deleted data that no expiration rule will remove
without a new commit.

## Moving a Database to the Optimizer

1. **Shadow.** Add the database to `reconciled-databases` only, with `launch-account` set. The
   daily reconciliation audits it while the legacy scheduler keeps running SE on it.
2. **Switch.** Add the database to `owned-databases` and exclude it from the legacy scheduler's SE
   run (its `--databaseFilter`). The first runs drain any backlog the audit found.
3. **Rollback.** Remove the database from `owned-databases` and the legacy exclusion, then run the
   legacy SE job for it rather than waiting for its next scheduled run.
