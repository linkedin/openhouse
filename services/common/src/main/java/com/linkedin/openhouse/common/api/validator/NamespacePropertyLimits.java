package com.linkedin.openhouse.common.api.validator;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Limits on a complete namespace property document, after any sparse edits have been applied. */
public final class NamespacePropertyLimits {
  private static final int MAX_PROPERTIES = 100;
  private static final int MAX_VALUE_BYTES = 4096;

  private NamespacePropertyLimits() {}

  public static void validate(Map<String, String> properties) {
    if (properties.size() > MAX_PROPERTIES) {
      throw new LimitExceededException(
          "A namespace may contain at most " + MAX_PROPERTIES + " properties");
    }
    if (properties.values().stream()
        .anyMatch(
            value ->
                value != null
                    && (value.length() > MAX_VALUE_BYTES
                        || value.getBytes(StandardCharsets.UTF_8).length > MAX_VALUE_BYTES))) {
      throw new LimitExceededException(
          "Each namespace property value may contain at most " + MAX_VALUE_BYTES + " UTF-8 bytes");
    }
  }

  public static final class LimitExceededException extends RuntimeException {
    private LimitExceededException(String message) {
      super(message);
    }
  }
}
