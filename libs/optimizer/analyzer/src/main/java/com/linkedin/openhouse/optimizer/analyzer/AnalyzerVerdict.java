package com.linkedin.openhouse.optimizer.analyzer;

/** An analyzer's judgment on whether a table needs an operation. */
public enum AnalyzerVerdict {

  /**
   * The operation does not apply to the table: the table has not opted in, or the table is a
   * replica and the operation runs only on primaries.
   */
  DISABLED,

  /**
   * The table needs the operation. The runner then applies scheduling mechanics (active-op dedup,
   * retry backoff) to decide when a PENDING operation is written.
   */
  YES,

  /** The table has opted in and does not need the operation now. */
  NO
}
