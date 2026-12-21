package com.linkedin.openhouse.optimizer.analyzer;

import static com.linkedin.openhouse.optimizer.analyzer.CadenceBasedStatsCollectionAnalyzer.STATS_ENABLED_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.util.List;
import java.util.Map;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

class StatsCollectionNamespaceTest {
  private static AnnotationConfigApplicationContext optimizerContext(String... properties) {
    AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
    TestPropertyValues.of(properties).applyTo(context);
    context.registerBean(TableStatsRepository.class, () -> mock(TableStatsRepository.class));
    context.registerBean(
        TableOperationsRepository.class, () -> mock(TableOperationsRepository.class));
    context.registerBean(
        TableOperationsHistoryRepository.class, () -> mock(TableOperationsHistoryRepository.class));
    context.register(
        OptimizerCatalogConfiguration.class,
        CadenceBasedStatsCollectionAnalyzer.class,
        CadenceBasedOrphanFilesDeletionAnalyzer.class,
        AnalyzerRunner.class);
    context.refresh();
    return context;
  }

  private static TableDto table(String name) {
    return TableDto.builder().databaseName("sales").tableId(name).tableUuid(name).build();
  }

  private static MockResponse defaults(String value) {
    return new MockResponse()
        .setHeader("Content-Type", "application/json")
        .setBody(
            "{\"namespace\":[\"sales\"],\"properties\":{\""
                + STATS_ENABLED_PROPERTY
                + "\":\""
                + value
                + "\"}}");
  }

  @Test
  void scanSharesOneDatabaseReadAndPicksUpChangesOnTheNextScan() throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext(
                "optimizer.catalog.uri=" + tables.url("/"),
                "optimizer.catalog.auth-token=test-token",
                "analyzer.ofd.enabled=true")) {
      TableStatsRepository stats = context.getBean(TableStatsRepository.class);
      TableOperationsRepository operations = context.getBean(TableOperationsRepository.class);
      when(stats.find(any(), any(), any(), any()))
          .thenReturn(
              List.of(
                  table("orders").toRow(),
                  table("returns").toRow(),
                  table("opt_out")
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "false"))
                      .build()
                      .toRow()));
      AnalyzeRequest scan = AnalyzeRequest.builder().databaseName("sales").build();
      AnalyzerRunner runner = context.getBean(AnalyzerRunner.class);
      tables.enqueue(defaults("True"));
      runner.analyze(scan);
      assertThat(tables.getRequestCount()).isOne();
      assertThat(tables.takeRequest().getHeader("Authorization")).isEqualTo("Bearer test-token");
      verify(operations).save(argThat(row -> row.getTableName().equals("orders")));
      verify(operations).save(argThat(row -> row.getTableName().equals("returns")));
      verify(operations, times(2)).save(any());

      tables.enqueue(defaults("false"));
      runner.analyze(scan);
      assertThat(tables.getRequestCount()).isEqualTo(2);
      verify(operations, times(2)).save(any());
    }
  }

  @Test
  void commitUsesDatabaseDefaultsWithoutPersistingThemAndKeepsOverridesOnLookupFailure()
      throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext("optimizer.catalog.uri=" + tables.url("/"))) {
      AnalyzerRunner runner = context.getBean(AnalyzerRunner.class);
      TableOperationsRepository operations = context.getBean(TableOperationsRepository.class);
      TableDto orders = table("orders");
      tables.enqueue(defaults("true"));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      verify(operations).save(argThat(row -> row.getTableName().equals("orders")));
      assertThat(orders.withDatabaseProperties(Map.of(STATS_ENABLED_PROPERTY, "true")).toRow())
          .isEqualTo(orders.toRow());
      tables.enqueue(new MockResponse().setResponseCode(404));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      tables.enqueue(new MockResponse().setResponseCode(503));
      TableDto explicit =
          table("explicit")
              .toBuilder()
              .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "TRUE"))
              .build();
      runner.analyze(AnalyzeRequest.builder().table(explicit).build());
      assertThat(tables.getRequestCount()).isEqualTo(3);
      verify(operations).save(argThat(row -> row.getTableName().equals("explicit")));
      verify(operations, times(2)).save(any());
      tables.enqueue(new MockResponse().setResponseCode(503));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      assertThat(tables.getRequestCount()).isEqualTo(4);
      verify(operations, times(2)).save(any());
    }
  }
}
