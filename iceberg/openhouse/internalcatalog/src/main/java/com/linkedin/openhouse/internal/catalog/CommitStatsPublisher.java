package com.linkedin.openhouse.internal.catalog;

/**
 * Transport that publishes {@link CommitStats} for a catalog change, plugged into {@link
 * CommitStatsPublishOperation}.
 *
 * <p>There is a single publish event for every kind of change: {@link CommitStats#getCommitType()}
 * says what happened. In particular a drop is not a separate call — it is a {@link CommitStats}
 * with {@link CommitType#DROP} that carries only the table's identity, so the implementation can
 * purge whatever it holds for the table. Kept free of any optimizer-client types so the internal
 * catalog does not depend on a specific transport.
 */
@FunctionalInterface
public interface CommitStatsPublisher {

  /**
   * Publish the stats for one catalog change. Runs on the post-commit runner's bounded worker pool
   * under a hard per-operation timeout, so implementations must tolerate interruption.
   *
   * @param stats the change to publish; never null
   * @throws Exception any failure; recorded by the runner as a failed operation, never propagated
   *     to the caller that committed or dropped the table
   */
  void publish(CommitStats stats) throws Exception;
}
