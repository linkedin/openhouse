package com.linkedin.openhouse.optimizer.analyzer;

import lombok.extern.slf4j.Slf4j;

/** Default {@link AnalyzerDecisionAuditor}: writes each decision to the DEBUG log. */
@Slf4j
public class LoggingAnalyzerDecisionAuditor implements AnalyzerDecisionAuditor {

  @Override
  public void record(AnalyzerDecisionEvent event) {
    log.debug(
        "Analyzer decision {} for {}.{} (uuid={}): {} {} {}",
        event.getOperationType(),
        event.getDatabaseName(),
        event.getTableName(),
        event.getTableUuid(),
        event.getDecision().getVerdict(),
        event.getDecision().getReason().getCode(),
        event.getDecision().getReason().getDetails());
  }
}
