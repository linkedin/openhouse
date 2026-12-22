# Optimizer snapshot expiration

The optimizer runs snapshot expiration (SE) on a table when the table's history still reaches
deleted data: a retained snapshot, branch or tag can see rows that a later delete, overwrite or
merge-on-read delete removed. The optimizer expires that history within 72 hours of the moment the
table's history policy makes it removable, and starts a table's next run at least 12 hours after
its last successful run. It runs beside the legacy daily SE job, and repeating SE on a table is
safe.

## Which tables have work

The analyzer decides from the snapshots, branches and tags the catalog publishes with each commit
and the optimizer stores on the table's `table_stats` row.

1. A retained snapshot is exposing when time travel to it reaches deleted data: a later commit on
   its line removed rows, or a later replace reset the table. The optimizer schedules only tables
   with an exposing snapshot; the legacy daily job expires snapshots on a table that only appends
   or only compacts, however many snapshots it keeps.
2. Each exposing snapshot becomes removable at the moment the SE job would first remove it if the
   table does not change. The job keeps snapshots younger than the history policy's age (three days
   when the policy sets none) and, when the policy sets versions, only that many.
3. A branch or tag other than `main` is dropped once its snapshot is older than its maximum ref
   age, its own or the table's `history.expire.max-ref-age-ms`. A branch or tag with neither is
   kept forever, as Iceberg keeps it, and the snapshots it keeps stay reachable.
4. A table is due from the earliest moment one of its exposing snapshots became removable. The
   deadline counts from that moment.

## How a table is covered

1. The catalog publishes every commit to a table in a published database, and every commit to a
   table in any other database that sets `optimizer.commitStatsCollectionEnabled=true`. The
   published databases are the set the deployment passes to `CommitStatsPublishOperation` (`*`
   for all databases). Each commit carries every retained snapshot and every branch and tag. The
   optimizer stores them and evaluates the table at once.
2. The analyzer app runs a full scan hourly and evaluates every table from its stored snapshots. A
   table whose old snapshots age past its policy without a new commit becomes due in the next
   scan.
3. The scheduler packs due tables by current data size into
   `SNAPSHOT_EXPIRATION_BATCH` jobs, at most 10 TB (decimal) and 50 tables per job by default. A
   table at or above the size cap, or of unknown size, runs in a job of its own. Every job launches
   under one account. For each table the job expires snapshots with the table's own history policy,
   validates the table, and reports SUCCESS or FAILED for the table's operation.

The analyzer sees a table's snapshots from its first published commit. Until then the legacy daily
job covers the table.

## Deadline and pacing

1. Removable work is expired within `deadline-hours` (72) of becoming removable.
2. A table's next run starts at least `min-interval-hours` (12) after its last successful run.
3. After a failure the table waits `failure-retry-minutes`, and after `failure-streak-threshold`
   consecutive failures the wait grows up to `failure-backoff-max-hours`.
4. Once a table has been due for `warning-hours` (48), it is scheduled as soon as no attempt is in
   flight and the minimum interval allows, ahead of any failure backoff.
5. The service and the analyzer app refuse to start with knobs that cannot meet the deadline: the
   deadline is at most 72 hours, the warning comes before it, and the minimum interval, the stale
   timeout and the longest backoff each fit between the warning and the deadline.

## Knobs

The optimizer service and the analyzer app read the `snapshot-expiration.*` and
`analyzer.snapshot-expiration.enabled` knobs. The scheduler app reads the
`optimizer.scheduler.snapshot-expiration.*` knobs.

| Property | Default | Meaning |
|----------|---------|---------|
| `analyzer.snapshot-expiration.enabled` | `false` | Turns on the SE analyzer. |
| `snapshot-expiration.databases` | empty | Databases the optimizer runs SE for, comma separated, or `*`. This is the rollout scope. |
| `snapshot-expiration.deadline-hours` | `72` | Longest removable work may remain; at most 72. |
| `snapshot-expiration.warning-hours` | `48` | Due time after which the table is logged as at risk and scheduled ahead of its failure backoff. |
| `snapshot-expiration.min-interval-hours` | `12` | Minimum time from a table's last successful run to its next run. |
| `snapshot-expiration.failure-retry-minutes` | `60` | Wait after a failure. |
| `snapshot-expiration.failure-streak-threshold` | `3` | Consecutive failures after which the wait grows. |
| `snapshot-expiration.failure-backoff-max-hours` | `6` | Ceiling on the failure backoff. |
| `snapshot-expiration.stale-timeout-hours` | `12` | An attempt with no outcome after this is presumed lost and retried. |
| `optimizer.scheduler.snapshot-expiration.enabled` | `false` | Registers SE with the scheduler. |
| `optimizer.scheduler.snapshot-expiration.max-terabytes-per-bin` | `10` | Size cap per job in decimal terabytes. |
| `optimizer.scheduler.snapshot-expiration.max-tables-per-bin` | `50` | Table cap per job; at most 200, the most tables one job accepts. The scheduler refuses to start with a larger value. |
| `optimizer.scheduler.snapshot-expiration.launch-account` | empty | Account every SE job launches under. The scheduler refuses to start with SE enabled and this empty. |

## Tables that need an operator

The analyzer logs these tables by name at WARN, in a line ending in `needs a human`, when it
evaluates them after each commit and in each hourly scan:

1. A table that has been due for `warning-hours` or longer, as at risk. The line gives the time the
   work became due. A table due for more than `deadline-hours` has missed its deadline.
2. A table whose last run succeeded but left work that was already due when the run was submitted.

## Rollout

1. Start with one database. Add it to the catalog's published databases and to
   `snapshot-expiration.databases`. Enable `analyzer.snapshot-expiration.enabled` on the service
   and the analyzer app. On the scheduler, enable `optimizer.scheduler.snapshot-expiration.enabled`
   and set `launch-account`. The legacy daily job keeps running SE on the database.
2. Grow the scope one database at a time. Each published commit carries the table's retained
   snapshots, and each `table_stats` row stores them at about 150 bytes per snapshot. Most tables
   keep a few snapshots and a streaming table can keep thousands. The full scan loads a database's
   tables at once, so each added database adds its snapshot history to the scan's memory.
3. Remove the database from both the published databases and `snapshot-expiration.databases` to
   turn SE off for it. The legacy daily job covers it as before.
