package com.linkedin.openhouse.tables.readbridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.openhouse.tables.model.TableDto;
import java.util.Map;

/**
 * Deployment-supplied column defaults (data only). Keyed by Iceberg field-id; values are Iceberg
 * single-value JSON. Policy (the opt-in) lives in {@link ReadBridgeConfigResolver}. Without a
 * deployment bean, the tables service registers a source with no defaults.
 */
public interface ColumnDefaultsSource {

  /**
   * Field-id → Iceberg single-value JSON. Empty/null stamps nothing. Must be a pure function of
   * {@code tableDto} (its schema and properties) so {@link ReadBridgeStripProtection} can compare
   * the base and incoming versions deterministically; out-of-band default changes bypass Type 1.
   * Throw {@link ColumnDefaultException} if a declared default cannot be applied: omitting it would
   * read as NULL. Any other exception is a bug and propagates as itself.
   */
  Map<Integer, JsonNode> defaults(TableDto tableDto) throws ColumnDefaultException;
}
