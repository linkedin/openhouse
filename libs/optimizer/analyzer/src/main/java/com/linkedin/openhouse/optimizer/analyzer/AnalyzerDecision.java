package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.TableDto;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import lombok.NonNull;
import lombok.Singular;
import lombok.Value;

/**
 * An analyzer's judgment for one (table, operation type): the {@link DecisionReason}, which
 * determines the {@link AnalyzerVerdict}, and the evidence behind it.
 *
 * <p>{@link #details} carries operation-specific evidence as string pairs, for example the opt-in
 * property name or the time of the last successful run.
 */
@Value
@Builder
public class AnalyzerDecision {

  @NonNull DecisionReason reason;

  @Singular Map<String, String> details;

  public AnalyzerVerdict getVerdict() {
    return reason.verdict();
  }

  /**
   * A {@link EligibilityReason#NOT_OPTED_IN} decision for a table that has not opted in through
   * {@code optInProperty}. Records the property name and, when the table sets it, the value it
   * holds.
   */
  public static AnalyzerDecision notOptedIn(String optInProperty, TableDto table) {
    AnalyzerDecisionBuilder decision =
        builder().reason(EligibilityReason.NOT_OPTED_IN).detail("optInProperty", optInProperty);
    Optional.ofNullable(table.getTableProperties().get(optInProperty))
        .ifPresent(value -> decision.detail("optInValue", value));
    return decision.build();
  }
}
