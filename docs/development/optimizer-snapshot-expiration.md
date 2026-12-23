# Optimizer snapshot expiration

The optimizer runs snapshot expiration (SE) on a table after each commit the catalog publishes for
it, and at least once every 72 hours. A table's next run starts at least 12 hours after its last
successful run. The scheduler packs the tables due for SE by size into batched jobs. The optimizer
runs beside the legacy daily SE job, and repeating SE on a table is safe.

## When a table is due

The analyzer queues SE for a primary table (a replica mirrors its primary's snapshots) in
`snapshot-expiration.databases` when any of these holds:

1. The table has no successful SE run.
2. The table's latest SE attempt failed.
3. The table committed after its last successful run finished. The optimizer records the time of
   every published commit on the table.
4. The table's last successful run is at least `backstop-hours` (60) old, so a run completes
   within `deadline-hours` (72) of the last one.

A table is queued only once `min-interval-hours` (12) have passed since its last successful run.
After a failure the table waits `failure-retry-minutes`, and after `failure-streak-threshold`
consecutive failures the wait grows up to `failure-backoff-max-hours`. The analyzer queues a table
again only after its previous attempt reports an outcome or passes `stale-timeout-hours`.

## How a table is covered

1. The catalog publishes every commit to a table in a published database. The published databases
   are the set the deployment passes to `CommitStatsPublishOperation` (`*` for all databases). A
   table that sets `optimizer.commitStatsCollectionEnabled` overrides its database: `true`
   publishes the table and any other value leaves it out.
2. The optimizer evaluates a table as soon as it receives the table's commit.
3. The analyzer app runs a full scan hourly and evaluates every table. The scan queues a table
   whose last successful run is at least `backstop-hours` old, so a table without commits still
   runs within the deadline.
4. The scheduler packs queued tables by current data size into `SNAPSHOT_EXPIRATION_BATCH` jobs,
   at most 10 TB (decimal) and 50 tables per job by default. A table at or above the size cap, or
   of unknown size, runs in a job of its own. Every job launches under one account.
5. For each table the job expires snapshots with the table's own history policy (three days when
   the policy sets no age), validates the table, and reports SUCCESS or FAILED for the table's
   operation.

## Knobs

The optimizer service and the analyzer app read the `snapshot-expiration.*` and
`analyzer.snapshot-expiration.enabled` knobs. The scheduler app reads the
`optimizer.scheduler.snapshot-expiration.*` knobs.

| Property | Default | Meaning |
|----------|---------|---------|
| `analyzer.snapshot-expiration.enabled` | `false` | Turns on the SE analyzer. |
| `snapshot-expiration.databases` | empty | Databases the optimizer runs SE for, comma separated, or `*`. This is the rollout scope. |
| `snapshot-expiration.backstop-hours` | `60` | Age of the last successful run at which the analyzer queues a table that has not committed. Must be shorter than `deadline-hours`. |
| `snapshot-expiration.deadline-hours` | `72` | Longest time from a table's last successful run to its next one, at most 72. A table held past it is logged for a person. |
| `snapshot-expiration.min-interval-hours` | `12` | Shortest time from a table's last successful run to its next run. |
| `snapshot-expiration.failure-retry-minutes` | `60` | Wait after a failure. |
| `snapshot-expiration.failure-streak-threshold` | `3` | Consecutive failures after which the wait grows. |
| `snapshot-expiration.failure-backoff-max-hours` | `6` | Ceiling on the failure backoff. |
| `snapshot-expiration.stale-timeout-hours` | `12` | An attempt with no outcome after this is presumed lost and queued again. |
| `optimizer.scheduler.snapshot-expiration.enabled` | `false` | Registers SE with the scheduler. |
| `optimizer.scheduler.snapshot-expiration.max-terabytes-per-bin` | `10` | Size cap per job in decimal terabytes. |
| `optimizer.scheduler.snapshot-expiration.max-tables-per-bin` | `50` | Table cap per job; at most 200, the most tables one job accepts. The scheduler refuses to start with a larger value. |
| `optimizer.scheduler.snapshot-expiration.launch-account` | empty | Account every SE job launches under. The scheduler refuses to start with SE enabled and this empty. |

## Tables that need an operator

The analyzer logs a table by name at WARN when the table needs a person: an attempt in flight or
the failure backoff holds the table, and either its last successful run is at least
`deadline-hours` old or its failed attempts in a row have reached `failure-streak-threshold`. The
log names the latest run's status and time and the number of failed attempts in a row. It logs the
table each time it evaluates it, after each commit and in each hourly scan, until a run succeeds.

## Rollout

1. Start with one database. Add it to the catalog's published databases and to
   `snapshot-expiration.databases`. Enable `analyzer.snapshot-expiration.enabled` on the service
   and the analyzer app. On the scheduler, enable `optimizer.scheduler.snapshot-expiration.enabled`
   and set `launch-account`. The legacy daily job keeps running SE on the database.
2. Add one database at a time the same way.
3. To turn SE off for a database, remove it from `snapshot-expiration.databases` and from the
   published databases. The legacy daily job covers it as before.
