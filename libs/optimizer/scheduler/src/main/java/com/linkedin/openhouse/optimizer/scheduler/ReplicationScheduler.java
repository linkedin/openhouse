package com.linkedin.openhouse.optimizer.scheduler;

import com.linkedin.openhouse.optimizer.db.OperationStatus;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.scheduler.client.ReplicationTaskLauncher;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Pageable;
import org.springframework.transaction.support.TransactionOperations;
import org.springframework.util.StringUtils;

@RequiredArgsConstructor
@Slf4j
public class ReplicationScheduler {
  private final TableOperationsRepository operations;
  private final ReplicationTaskLauncher launcher;
  private final TransactionOperations transactions;

  public void scheduleForTable(String tableUuid) {
    operations
        .find(
            Optional.of(OperationTypeDto.REPLICATION.toDb()),
            Optional.of(OperationStatus.PENDING),
            Optional.of(tableUuid),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Pageable.unpaged())
        .forEach(
            row -> {
              try {
                // One transaction per destination. Process loss rolls back its claim; a retry uses
                // the same operation ID even if the first Airflow request was already accepted.
                transactions.executeWithoutResult(status -> submit(row));
              } catch (RuntimeException failure) {
                log.error(
                    "Replication submission {} remains pending for retry", row.getId(), failure);
              }
            });
  }

  public void retryPendingBefore(Instant cutoff) {
    operations.findPendingReplicationTablesBefore(cutoff).forEach(this::scheduleForTable);
  }

  private void submit(TableOperationsRow row) {
    List<String> id = List.of(row.getId());
    if (operations.updateBatch(
            id,
            OperationStatus.PENDING,
            OperationStatus.SCHEDULING,
            Optional.of(Instant.now()),
            Optional.empty())
        != 1) {
      return;
    }
    String runId = launcher.submit(TableOperationDto.fromRow(row));
    if (!StringUtils.hasText(runId)) {
      throw new IllegalStateException(
          "Replication setup did not return a run ID for " + row.getId());
    }
    if (operations.updateBatch(
            id,
            OperationStatus.SCHEDULING,
            OperationStatus.SCHEDULED,
            Optional.empty(),
            Optional.of(runId))
        != 1) {
      throw new IllegalStateException("Lost replication claim for " + row.getId());
    }
  }
}
