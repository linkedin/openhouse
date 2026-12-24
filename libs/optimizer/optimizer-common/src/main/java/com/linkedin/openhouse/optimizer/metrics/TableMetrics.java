package com.linkedin.openhouse.optimizer.metrics;

/** Canonical metric names and common unit strings for table maintenance SLO observations. */
public final class TableMetrics {

  /**
   * Epoch timestamp in milliseconds when a table's oldest un-maintained data became due under its
   * policy. {@code null} means caught up (nothing due); {@code 0} means broken/missing state.
   * Overdue duration at any instant is {@code max(0, now - due_at)}.
   */
  public static final String DUE_AT = "due_at";

  /** Bytes due for removal under the table's policy (retention, expired snapshots, or orphans). */
  public static final String DUE_BYTES = "due_bytes";

  /**
   * Common unit strings. The wire and storage contract accepts any non-blank unit string, except
   * that a series registered via {@link TableMetricSpec} accepts only its own unit.
   */
  public static final String UNIT_EPOCH_MS = "epoch_ms";

  public static final String UNIT_MS = "ms";
  public static final String UNIT_BYTES = "bytes";
  public static final String UNIT_COUNT = "count";
  public static final String UNIT_RATIO = "ratio";

  private TableMetrics() {}
}
