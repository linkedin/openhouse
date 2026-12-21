package com.linkedin.openhouse.optimizer.api.spec;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Request body for {@code PUT /v1/optimizer/snapshot-expiration/{tableUuid}}: a table's snapshot
 * expiration assessment made outside a commit, such as after an expiration run.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RecordSnapshotExpirationRequest {
  private String databaseName;
  private String tableName;
  private SnapshotExpiration snapshotExpiration;
}
