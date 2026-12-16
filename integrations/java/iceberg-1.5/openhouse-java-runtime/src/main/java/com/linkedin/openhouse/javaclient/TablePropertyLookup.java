package com.linkedin.openhouse.javaclient;

import java.util.Map;
import java.util.function.Supplier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;

/** Property lookup bound to one table and its enclosing database. */
public class TablePropertyLookup {
  private final Supplier<Map<String, String>> tableProperties;
  private final Supplier<Map<String, String>> databaseProperties;

  protected TablePropertyLookup(
      Supplier<Map<String, String>> tableProperties,
      Supplier<Map<String, String>> databaseProperties) {
    this.tableProperties = tableProperties;
    this.databaseProperties = databaseProperties;
  }

  /**
   * Returns the table override, otherwise the database default, or null if neither sets the key.
   */
  public final String getEffectiveTableProperty(String key) {
    String override = tableProperties.get().get(key);
    if (override != null) {
      return override;
    }
    try {
      return databaseProperties.get().get(key);
    } catch (NoSuchNamespaceException missing) {
      return null;
    }
  }
}
