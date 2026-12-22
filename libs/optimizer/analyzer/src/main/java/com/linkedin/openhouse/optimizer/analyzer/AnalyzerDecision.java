package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.TableDto;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import lombok.NonNull;
import lombok.Singular;
import lombok.Value;

/**
 * An analyzer's judgment for one (table, operation type): the {@link AnalyzerVerdict}, a reason
 * code, and the evidence behind it.
 *
 * <p>{@link #reason} is a short upper-snake-case code. The shared codes are constants here and on
 * {@link CadencePolicy}; an analyzer may define its own. {@link #details} carries operation
 * specific evidence as string pairs, for example the opt-in property name or the time of the last
 * successful run.
 */
@Value
@Builder
public class AnalyzerDecision {

  /** The table is a replica and the operation runs only on primary tables. */
  public static final String REPLICA_TABLE = "REPLICA_TABLE";

  /** The table has not set the operation's opt-in property to {@code true}. */
  public static final String NOT_OPTED_IN = "NOT_OPTED_IN";

  @NonNull AnalyzerVerdict verdict;

  @NonNull String reason;

  @Singular Map<String, String> details;

  /**
   * A {@link AnalyzerVerdict#DISABLED} decision for a table that has not opted in through {@code
   * optInProperty}. Records the property name and, when the table sets it, the value it holds.
   */
  public static AnalyzerDecision notOptedIn(String optInProperty, TableDto table) {
    AnalyzerDecisionBuilder decision =
        builder()
            .verdict(AnalyzerVerdict.DISABLED)
            .reason(NOT_OPTED_IN)
            .detail("optInProperty", optInProperty);
    Optional.ofNullable(table.getTableProperties().get(optInProperty))
        .ifPresent(value -> decision.detail("optInValue", value));
    return decision.build();
  }
}
