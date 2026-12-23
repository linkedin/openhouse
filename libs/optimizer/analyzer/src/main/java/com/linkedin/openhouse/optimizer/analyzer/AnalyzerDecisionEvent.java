package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import java.time.Instant;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * One audit record: the analyzer's {@link AnalyzerDecision} for one table and operation type. A
 * reader who needs the scheduling outcome joins to {@code table_operations} on table UUID,
 * operation type and time.
 */
@Value
@Builder
public class AnalyzerDecisionEvent {

  /** When the analyzer made the decision. */
  @NonNull Instant decidedAt;

  @NonNull OperationTypeDto operationType;

  @NonNull String tableUuid;

  @NonNull String databaseName;

  @NonNull String tableName;

  @NonNull AnalyzerDecision decision;
}
