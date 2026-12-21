package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.db.OperationStatus;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Pageable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Reconciles a committed policy revision, independently of periodic maintenance analysis. */
@Component
@RequiredArgsConstructor
public class ReplicationPolicyAnalyzer {
  private final JdbcTemplate jdbc;
  private final TableOperationsRepository operations;

  @Transactional
  public void analyze(TableDto table, long revision, Map<String, String> destinations) {
    String uuid = table.getTableUuid();
    jdbc.update(
        "INSERT INTO replication_policy_revision (table_uuid, revision) VALUES (?, -1) "
            + "ON DUPLICATE KEY UPDATE table_uuid = VALUES(table_uuid)",
        uuid);
    if (jdbc.update(
            "UPDATE replication_policy_revision SET revision = ? WHERE table_uuid = ? AND revision < ?",
            revision,
            uuid,
            revision)
        == 0) {
      return;
    }
    List<String> stale =
        operations
            .find(
                Optional.of(OperationTypeDto.REPLICATION.toDb()),
                Optional.of(OperationStatus.PENDING),
                Optional.of(uuid),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Pageable.unpaged())
            .stream()
            .map(row -> row.getId())
            .collect(Collectors.toList());
    if (!stale.isEmpty()) {
      operations.cancel(stale);
    }
    if (!table.isPrimary()) {
      return;
    }
    destinations.forEach(
        (destination, interval) -> {
          TableOperationDto op = TableOperationDto.pending(table, OperationTypeDto.REPLICATION, 1);
          op.setReplicationDestination(destination);
          op.setReplicationInterval(interval);
          op.setReplicationOwner(table.getTableProperties().get("openhouse.tableCreator"));
          operations.save(op.toRow());
        });
  }
}
