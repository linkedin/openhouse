package com.linkedin.openhouse.internal.catalog;

import com.linkedin.openhouse.common.exception.CommitRejectedException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;

/**
 * Keeps a replica's schema history identical to its source's, schema-id for schema-id.
 *
 * <p>Replication copies the source's snapshots, and each snapshot names its schema by schema-id.
 * The replica therefore stores the schemas a replica commit sends exactly as sent, without schema
 * evolution checks: the source already validated every one. The only check is that the sent schemas
 * continue the replica's history. A schema-id the replica has must name the same schema, and a new
 * schema-id must be the replica's next one. Anything else means the two histories have diverged, so
 * the commit is rejected rather than leaving snapshots pointing at the wrong schemas.
 *
 * <p>New schema-ids must be contiguous because Iceberg's {@link TableMetadata.Builder} cannot place
 * a schema at an arbitrary id: it assigns the next one. Iceberg only skips schema-ids once unused
 * schemas can be removed, which the Iceberg versions OpenHouse runs do not support.
 */
public final class ReplicaSchemaHistory {

  /** Phrase every rejection carries, so clients can classify it. */
  public static final String DIVERGED = "does not continue the replica's schema history";

  private ReplicaSchemaHistory() {}

  /**
   * Returns the sent schemas the replica lacks, in schema-id order.
   *
   * <p>For example, a replica with schema-ids 0 and 1 accepts {@code [1, 2, 3]} and returns schemas
   * 2 and 3, but rejects {@code [3]}, which skips 2.
   *
   * @param table table name, for the rejection message
   * @param replica the replica's schemas by schema-id
   * @param sent schemas the commit sends, in order, each carrying its source schema-id
   * @return schemas to add, in schema-id order; empty when the replica has them all
   * @throws CommitRejectedException if the sent schemas do not continue the replica's history
   */
  public static List<Schema> newSchemas(
      String table, Map<Integer, Schema> replica, List<Schema> sent) {
    int nextId = replica.keySet().stream().mapToInt(Integer::intValue).max().orElse(-1) + 1;
    Map<Integer, Schema> added = new LinkedHashMap<>();
    for (Schema schema : sent) {
      int id = schema.schemaId();
      Schema known = replica.containsKey(id) ? replica.get(id) : added.get(id);
      if (known != null) {
        if (!known.sameSchema(schema)) {
          throw diverged(table, String.format("schema-id %d differs from the replica's", id));
        }
        continue;
      }
      if (id != nextId) {
        throw diverged(
            table,
            String.format("schema-id %d is not the replica's next schema-id %d", id, nextId));
      }
      Optional<Schema> duplicate =
          replica.values().stream().filter(existing -> existing.sameSchema(schema)).findFirst();
      if (duplicate.isPresent()) {
        throw diverged(
            table,
            String.format(
                "schema-id %d repeats the replica's schema-id %d", id, duplicate.get().schemaId()));
      }
      added.put(id, schema);
      nextId++;
    }
    return new ArrayList<>(added.values());
  }

  /**
   * Adds the sent schemas {@code metadata} lacks at their source schema-ids and makes {@code
   * currentSchemaId} current.
   *
   * @param table table name, for the rejection message
   * @param metadata the replica's metadata
   * @param sent schemas the commit sends, as for {@link #newSchemas}
   * @param currentSchemaId the source's current schema-id
   * @return {@code metadata} with the schema history extended
   * @throws CommitRejectedException if the sent schemas do not continue the replica's history, or
   *     {@code currentSchemaId} names no schema
   */
  public static TableMetadata apply(
      String table, TableMetadata metadata, List<Schema> sent, int currentSchemaId) {
    List<Schema> toAdd = newSchemas(table, metadata.schemasById(), sent);
    TableMetadata.Builder builder = TableMetadata.buildFrom(metadata);
    int lastColumnId = metadata.lastColumnId();
    for (Schema schema : toAdd) {
      lastColumnId = Math.max(lastColumnId, schema.highestFieldId());
      builder.addSchema(schema, lastColumnId);
    }
    boolean currentKnown =
        metadata.schemasById().containsKey(currentSchemaId)
            || toAdd.stream().anyMatch(schema -> schema.schemaId() == currentSchemaId);
    if (!currentKnown) {
      throw diverged(table, String.format("current schema-id %d is unknown", currentSchemaId));
    }
    TableMetadata updated = builder.setCurrentSchema(currentSchemaId).build();
    for (Schema schema : toAdd) {
      Schema stored = updated.schemasById().get(schema.schemaId());
      if (stored == null || !stored.sameSchema(schema)) {
        throw diverged(
            table,
            String.format("schema-id %d could not be added at that schema-id", schema.schemaId()));
      }
    }
    return updated;
  }

  private static CommitRejectedException diverged(String table, String reason) {
    return new CommitRejectedException(
        String.format(
            "Replica commit to %s %s: %s. Repair the replica's metadata so its schemas match the"
                + " source's, schema-id for schema-id.",
            table, DIVERGED, reason));
  }
}
