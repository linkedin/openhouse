package com.linkedin.openhouse.optimizer.observation;

/** Canonical metric names and common unit strings for table maintenance SLO observations. */
public final class ObservationMetrics {

  /**
   * Epoch timestamp in milliseconds when a table's oldest un-maintained data became due under its
   * policy. {@code null} means caught up (nothing due); {@code 0} means broken/missing state.
   * Overdue duration at any instant is {@code max(0, now - due_at)}.
   */
  public static final String DUE_AT = "due_at";

  /** Bytes due for removal under the table's policy (retention, expired snapshots, or orphans). */
  public static final String DUE_BYTES = "due_bytes";

  /**
   * Prefix for append-only per-run telemetry observations (e.g. {@code run.est_mb_sec}, {@code
   * run.wall_time_ms}, {@code run.bytes_read}). Append-only sinks (such as Kafka) publish these for
   * per-table cost/TCO aggregation over time; state sinks ({@link DbObservationSink}) skip them so
   * they do not multiply database writes or overwrite prior runs.
   */
  public static final String RUN_METRIC_PREFIX = "run.";

  /** Common unit strings (the wire and storage contract accepts any non-blank unit string). */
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

  private ObservationMetrics() {}
}
