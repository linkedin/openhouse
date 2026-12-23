package com.linkedin.openhouse.optimizer.analyzer;

/** An {@link AnalyzerDecisionAuditor} could not record a decision. */
public class AnalyzerAuditException extends Exception {

  public AnalyzerAuditException(String message, Throwable cause) {
    super(message, cause);
  }
}
