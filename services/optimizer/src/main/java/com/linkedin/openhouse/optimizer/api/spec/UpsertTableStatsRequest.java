package com.linkedin.openhouse.optimizer.api.spec;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request body for {@code PUT /v1/table-stats/{tableUuid}}.
 *
 * <p>{@code tableUuid} comes from the path variable. {@code databaseName} and {@code tableName} are
 * denormalized display columns carried in the body.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UpsertTableStatsRequest {

  /** Denormalized database name for display. */
  private String databaseName;

  /** Denormalized table name for display. */
  private String tableName;

  /** Combined snapshot + delta stats payload from this commit. */
  private TableStatsPayload stats;

  /** Current table properties snapshot (e.g. maintenance opt-in flags). */
  private Map<String, String> tableProperties;

  /** Every snapshot the table's metadata retains as of this commit; stored as empty if absent. */
  private List<Snapshot> snapshots;

  /** Every branch and tag of the table as of this commit; stored as empty if absent. */
  private List<SnapshotRef> refs;

  /**
   * Build the internal-model {@link com.linkedin.openhouse.optimizer.model.TableStatsDto} described
   * by this request. {@code tableUuid} comes from the URL path, not the body. {@code updatedAt} is
   * left {@code null}; the service stamps it server-side at write time.
   */
  public com.linkedin.openhouse.optimizer.model.TableStatsDto toModel(String tableUuid) {
    com.linkedin.openhouse.optimizer.model.TableStatsDto payload =
        stats == null
            ? new com.linkedin.openhouse.optimizer.model.TableStatsDto()
            : stats.toModel();
    return payload
        .toBuilder()
        .tableUuid(tableUuid)
        .databaseName(databaseName)
        .tableName(tableName)
        .tableProperties(tableProperties != null ? tableProperties : Collections.emptyMap())
        .snapshots(
            Optional.ofNullable(snapshots).orElse(Collections.emptyList()).stream()
                .map(Snapshot::toModel)
                .collect(Collectors.toList()))
        .refs(
            Optional.ofNullable(refs).orElse(Collections.emptyList()).stream()
                .map(SnapshotRef::toModel)
                .collect(Collectors.toList()))
        .build();
  }
}
