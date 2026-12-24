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

  /** The worker's {@code run.*} measurements go on the operation event, not in table state. */
  public static final String RUN_METRIC_PREFIX = "run.";

  /**
   * Common unit strings. The wire and storage contract accepts any non-blank unit string, except
   * that a series registered via {@link TableMetricSpec} accepts only its own unit.
   */
  public static final String UNIT_EPOCH_MS = "epoch_ms";

  public static final String UNIT_MS = "ms";
  public static final String UNIT_BYTES = "bytes";
  public static final String UNIT_COUNT = "count";
  public static final String UNIT_RATIO = "ratio";
  public static final String UNIT_MB_SEC = "mb_sec";

  /** Returns true if {@code metric} is an append-only per-run telemetry metric. */
  public static boolean isRunMetric(String metric) {
    return metric != null && metric.startsWith(RUN_METRIC_PREFIX);
  }

  /** Strips {@link #RUN_METRIC_PREFIX} from a run metric name. */
  public static String stripRunPrefix(String metric) {
    return isRunMetric(metric) ? metric.substring(RUN_METRIC_PREFIX.length()) : metric;
  }

  private TableMetrics() {}
}
