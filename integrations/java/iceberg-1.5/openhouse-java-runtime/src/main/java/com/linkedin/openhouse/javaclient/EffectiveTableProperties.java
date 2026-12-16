package com.linkedin.openhouse.javaclient;

import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;

/** Resolves table properties with defaults from the table's database. */
public final class EffectiveTableProperties {
  private EffectiveTableProperties() {}

  /** Uses the loaded table's properties; reads its namespace only if the table omits the key. */
  public static Optional<String> getEffectiveTableProperty(
      Table table, SupportsNamespaces catalog, Namespace namespace, String key) {
    return resolveTableProperty(
        key, table.properties(), () -> catalog.loadNamespaceMetadata(namespace));
  }

  /** Applies the same precedence to an existing snapshot and a possibly cached namespace read. */
  public static Optional<String> resolveTableProperty(
      String key,
      Map<String, String> tableProperties,
      Supplier<Map<String, String>> databaseProperties) {
    Optional<String> override = Optional.ofNullable(tableProperties.get(key));
    if (override.isPresent()) {
      return override;
    }
    try {
      return Optional.ofNullable(databaseProperties.get().get(key));
    } catch (NoSuchNamespaceException missing) {
      return Optional.empty();
    }
  }
}
