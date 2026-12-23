package com.linkedin.openhouse.optimizer.analyzer;

/** {@link CadencePolicy}'s reasons, judged from the table's most recent completed run. */
public enum CadenceReason implements DecisionReason {

  /** The table has no completed run of this operation. */
  NEVER_RUN(AnalyzerVerdict.RUN),

  /** The most recent completed run failed. */
  LAST_RUN_FAILED(AnalyzerVerdict.RUN),

  /** The most recent run succeeded longer ago than the success interval. */
  SUCCESS_INTERVAL_ELAPSED(AnalyzerVerdict.RUN),

  /** The most recent run succeeded within the success interval. */
  WITHIN_SUCCESS_INTERVAL(AnalyzerVerdict.SKIP);

  private final AnalyzerVerdict verdict;

  CadenceReason(AnalyzerVerdict verdict) {
    this.verdict = verdict;
  }

  @Override
  public AnalyzerVerdict verdict() {
    return verdict;
  }
}
