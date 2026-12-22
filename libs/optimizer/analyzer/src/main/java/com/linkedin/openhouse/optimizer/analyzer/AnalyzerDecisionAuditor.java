package com.linkedin.openhouse.optimizer.analyzer;

/**
 * Records every analyzer decision, whatever its verdict. {@link AnalyzerRunner} calls {@link
 * #record} once per (table, operation type) it evaluates, before any scheduling work. A deployment
 * replaces the default {@link LoggingAnalyzerDecisionAuditor} by registering its own bean of this
 * type.
 */
public interface AnalyzerDecisionAuditor {

  /**
   * Records one decision.
   *
   * @throws AnalyzerAuditException when the record cannot be written; the runner logs it and
   *     continues the pass
   */
  void record(AnalyzerDecisionEvent event) throws AnalyzerAuditException;
}
