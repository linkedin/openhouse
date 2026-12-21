package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.SnapshotExpirationDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.repository.SnapshotExpirationRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class SnapshotExpirationDueRunnerTest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  @Mock private SnapshotExpirationRepository assessments;
  @Mock private TableStatsRepository statsRepo;
  @Mock private AnalyzerRunner analyzerRunner;

  @Test
  void evaluatesEachDueTableWithStatsForSnapshotExpirationOnly() {
    when(assessments.findDue(eq(NOW), eq(""), any()))
        .thenReturn(List.of(due("uuid-a").toRow(), due("uuid-b").toRow()));
    when(statsRepo.findAllById(List.of("uuid-a", "uuid-b")))
        .thenReturn(
            List.of(
                TableStatsDto.builder()
                    .tableUuid("uuid-a")
                    .databaseName("db1")
                    .tableName("uuid-a")
                    .build()
                    .toRow()));

    int evaluated =
        new SnapshotExpirationDueRunner(assessments, statsRepo, analyzerRunner).run(NOW);

    ArgumentCaptor<AnalyzeRequest> request = ArgumentCaptor.forClass(AnalyzeRequest.class);
    verify(analyzerRunner, times(1)).analyze(request.capture());
    assertThat(evaluated).isEqualTo(1);
    assertThat(request.getValue().getTable().map(TableDto::getTableUuid)).contains("uuid-a");
    assertThat(request.getValue().getOperationTypes())
        .isEqualTo(Set.of(OperationTypeDto.SNAPSHOT_EXPIRATION));
  }

  private static SnapshotExpirationDto due(String tableUuid) {
    return SnapshotExpirationDto.builder()
        .tableUuid(tableUuid)
        .databaseName("db1")
        .tableName(tableUuid)
        .metadataUpdatedAt(NOW)
        .assessedAt(NOW)
        .expirableSince(NOW)
        .build();
  }
}
