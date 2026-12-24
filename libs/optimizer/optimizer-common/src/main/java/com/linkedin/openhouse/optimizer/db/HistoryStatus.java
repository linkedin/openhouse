package com.linkedin.openhouse.optimizer.db;

/**
 * Worker result stored in {@code table_operations.outcome}.
 *
 * <p>Self-contained: no references to api/ or model/ types.
 */
public enum HistoryStatus {

  /** The Spark job for this operation completed successfully. */
  SUCCESS,

  /** The Spark job for this operation failed. */
  FAILED
}
