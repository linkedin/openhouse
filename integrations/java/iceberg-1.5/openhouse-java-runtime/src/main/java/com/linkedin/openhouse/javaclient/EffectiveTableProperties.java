package com.linkedin.openhouse.javaclient;

import java.util.Map;
import java.util.Optional;

/** Resolves table properties with defaults from the table's database. */
public final class EffectiveTableProperties {
  private EffectiveTableProperties() {}

  /**
   * Returns the table override, otherwise the database default, or empty if neither sets the key.
   */
  public static Optional<String> getEffectiveTableProperty(
      Map<String, String> tableProperties, Map<String, String> databaseProperties, String key) {
    return Optional.ofNullable(tableProperties.getOrDefault(key, databaseProperties.get(key)));
  }
}
