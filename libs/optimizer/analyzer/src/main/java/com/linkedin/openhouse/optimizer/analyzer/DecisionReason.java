package com.linkedin.openhouse.optimizer.analyzer;

/**
 * Why an analyzer reached a decision. Each reason belongs to one {@link AnalyzerVerdict}, so a
 * decision built from a reason always pairs the two consistently. An analyzer with its own rules
 * declares them as an enum implementing this interface, the way {@link CadenceReason} does.
 */
public interface DecisionReason {

  /** The verdict this reason produces. */
  AnalyzerVerdict verdict();

  /** The upper-snake-case code written to the audit record. */
  String name();
}
