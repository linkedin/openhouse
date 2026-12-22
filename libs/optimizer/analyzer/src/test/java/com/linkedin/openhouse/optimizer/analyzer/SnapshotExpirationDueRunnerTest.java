package com.linkedin.openhouse.optimizer.analyzer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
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
import org.springframework.data.domain.PageRequest;

@ExtendWith(MockitoExtension.class)
class SnapshotExpirationDueRunnerTest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  @Mock private SnapshotExpirationRepository assessments;
  @Mock private TableStatsRepository statsRepo;
  @Mock private AnalyzerRunner analyzerRunner;
  @Mock private SnapshotExpirationAnalyzer analyzer;

  @Test
  void evaluatesEachDueTableWithStatsForSnapshotExpirationOnly() {
    when(analyzer.owns("db1")).thenReturn(true);
    when(assessments.findDue(eq(NOW), eq(""), any()))
        .thenReturn(List.of(due("uuid-a", "db1").toRow(), due("uuid-b", "db1").toRow()));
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
        new SnapshotExpirationDueRunner(assessments, statsRepo, analyzerRunner, analyzer).run(NOW);

    ArgumentCaptor<AnalyzeRequest> request = ArgumentCaptor.forClass(AnalyzeRequest.class);
    verify(analyzerRunner, times(1)).analyze(request.capture());
    assertThat(evaluated).isEqualTo(1);
    assertThat(request.getValue().getTable().map(TableDto::getTableUuid)).contains("uuid-a");
    assertThat(
            request
                .getValue()
                .getTable()
                .map(TableDto::getStats)
                .map(TableStatsDto::getSnapshotExpiration))
        .contains(due("uuid-a", "db1"));
    assertThat(request.getValue().getOperationTypes())
        .isEqualTo(Set.of(OperationTypeDto.SNAPSHOT_EXPIRATION));
  }

  @Test
  void skipsDueTablesOutsideOwnedDatabasesBeforeLoadingStats() {
    when(analyzer.owns("db1")).thenReturn(true);
    when(analyzer.owns("db2")).thenReturn(false);
    when(assessments.findDue(eq(NOW), eq(""), any()))
        .thenReturn(List.of(due("uuid-a", "db1").toRow(), due("uuid-b", "db2").toRow()));
    when(statsRepo.findAllById(List.of("uuid-a")))
        .thenReturn(
            List.of(
                TableStatsDto.builder()
                    .tableUuid("uuid-a")
                    .databaseName("db1")
                    .tableName("uuid-a")
                    .build()
                    .toRow()));

    int evaluated =
        new SnapshotExpirationDueRunner(assessments, statsRepo, analyzerRunner, analyzer).run(NOW);

    assertThat(evaluated).isEqualTo(1);
    verify(statsRepo, never()).findAllById(List.of("uuid-a", "uuid-b"));
  }

  @Test
  void readsTheNextPageAfterTheLastTableOfAFullPage() {
    when(analyzer.owns("db1")).thenReturn(true);
    when(assessments.findDue(NOW, "", PageRequest.of(0, 2)))
        .thenReturn(List.of(due("uuid-a", "db1").toRow(), due("uuid-b", "db1").toRow()));
    when(assessments.findDue(NOW, "uuid-b", PageRequest.of(0, 2)))
        .thenReturn(List.of(due("uuid-c", "db1").toRow()));
    when(statsRepo.findAllById(List.of("uuid-a", "uuid-b")))
        .thenReturn(
            List.of(
                TableStatsDto.builder()
                    .tableUuid("uuid-a")
                    .databaseName("db1")
                    .tableName("uuid-a")
                    .build()
                    .toRow(),
                TableStatsDto.builder()
                    .tableUuid("uuid-b")
                    .databaseName("db1")
                    .tableName("uuid-b")
                    .build()
                    .toRow()));
    when(statsRepo.findAllById(List.of("uuid-c")))
        .thenReturn(
            List.of(
                TableStatsDto.builder()
                    .tableUuid("uuid-c")
                    .databaseName("db1")
                    .tableName("uuid-c")
                    .build()
                    .toRow()));

    int evaluated =
        new SnapshotExpirationDueRunner(assessments, statsRepo, analyzerRunner, analyzer, 2)
            .run(NOW);

    assertThat(evaluated).isEqualTo(3);
    verify(analyzerRunner, times(3)).analyze(any());
  }

  private static SnapshotExpirationDto due(String tableUuid, String databaseName) {
    return SnapshotExpirationDto.builder()
        .tableUuid(tableUuid)
        .databaseName(databaseName)
        .tableName(tableUuid)
        .metadataUpdatedAt(NOW)
        .assessedAt(NOW)
        .expirableSince(NOW)
        .build();
  }
}
