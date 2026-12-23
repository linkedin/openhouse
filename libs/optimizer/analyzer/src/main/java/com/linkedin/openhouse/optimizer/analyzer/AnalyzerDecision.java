package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.TableDto;
import java.util.Optional;
import lombok.AllArgsConstructor;
import lombok.NonNull;
import lombok.Value;

/** An analyzer's judgment for one (table, operation type): the verdict and the reason for it. */
@Value
@AllArgsConstructor(staticName = "of")
public class AnalyzerDecision {

  @NonNull AnalyzerVerdict verdict;

  @NonNull DecisionReason reason;

  /**
   * A {@link AnalyzerVerdict#DISABLED} decision with reason {@code NOT_OPTED_IN} for a table that
   * has not opted in through {@code optInProperty}. Records the property name and, when the table
   * sets it, the value it holds.
   */
  public static AnalyzerDecision notOptedIn(String optInProperty, TableDto table) {
    DecisionReason.DecisionReasonBuilder reason =
        DecisionReason.builder().code("NOT_OPTED_IN").detail("optInProperty", optInProperty);
    Optional.ofNullable(table.getTableProperties().get(optInProperty))
        .ifPresent(value -> reason.detail("optInValue", value));
    return of(AnalyzerVerdict.DISABLED, reason.build());
  }
}
