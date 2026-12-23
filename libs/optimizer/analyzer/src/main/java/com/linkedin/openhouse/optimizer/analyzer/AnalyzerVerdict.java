package com.linkedin.openhouse.optimizer.analyzer;

/** An analyzer's judgment on whether a table needs an operation. */
public enum AnalyzerVerdict {

  /**
   * The operation does not apply to the table: the table has not opted in, or the table is a
   * replica and the operation runs only on primaries.
   */
  DISABLED,

  /**
   * The table needs the operation. The runner then applies the scheduling gates (active op, retry
   * backoff, next eligible time) to decide when a PENDING operation is written.
   */
  RUN,

  /** The table has opted in and does not need the operation now. */
  SKIP
}
