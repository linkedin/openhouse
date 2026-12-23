package com.linkedin.openhouse.optimizer.analyzer;

/**
 * Reasons a table is {@link AnalyzerVerdict#DISABLED} for an operation, shared by all analyzers.
 */
public enum EligibilityReason implements DecisionReason {

  /** The table has not set the operation's opt-in property to {@code true}. */
  NOT_OPTED_IN,

  /** The table is a replica and the operation runs only on primary tables. */
  REPLICA_TABLE;

  @Override
  public AnalyzerVerdict verdict() {
    return AnalyzerVerdict.DISABLED;
  }
}
