package com.linkedin.openhouse.optimizer.observation;

/** Canonical metric names for table maintenance SLO observations. */
public final class ObservationMetrics {

  /**
   * Time in milliseconds by which a table's oldest uncleaned/unprocessed state exceeds its policy.
   */
  public static final String OVERDUE_TIME = "overdue_time";

  /** Bytes waiting past policy (e.g. overdue retention, expired snapshots, or orphan files). */
  public static final String OVERDUE_BYTES = "overdue_bytes";

  private ObservationMetrics() {}
}
