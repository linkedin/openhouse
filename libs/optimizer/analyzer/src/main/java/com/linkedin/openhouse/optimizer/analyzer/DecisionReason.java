package com.linkedin.openhouse.optimizer.analyzer;

import java.util.Map;
import lombok.Builder;
import lombok.NonNull;
import lombok.Singular;
import lombok.Value;

/**
 * Why an analyzer reached its verdict: an upper-snake-case code such as {@code NOT_OPTED_IN} or
 * {@code LAST_RUN_FAILED}, and operation-specific evidence as string pairs, such as the opt-in
 * property name or the time of the last successful run. Each analyzer chooses its own codes.
 */
@Value
@Builder
public class DecisionReason {

  @NonNull String code;

  @Singular Map<String, String> details;

  /** A reason with no details. */
  public static DecisionReason of(String code) {
    return builder().code(code).build();
  }
}
