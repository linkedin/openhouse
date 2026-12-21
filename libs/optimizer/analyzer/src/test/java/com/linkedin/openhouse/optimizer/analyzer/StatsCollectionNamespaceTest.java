package com.linkedin.openhouse.optimizer.analyzer;

import static com.linkedin.openhouse.optimizer.analyzer.CadenceBasedOrphanFilesDeletionAnalyzer.OFD_ENABLED_PROPERTY;
import static com.linkedin.openhouse.optimizer.analyzer.CadenceBasedStatsCollectionAnalyzer.STATS_ENABLED_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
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
    return table("sales", name);
  }

  private static TableDto table(String database, String name) {
    return TableDto.builder().databaseName(database).tableId(name).tableUuid(name).build();
  }

  private static MockResponse defaults(String database, String value) {
    return new MockResponse()
        .setHeader("Content-Type", "application/json")
        .setBody(
            "{\"namespace\":[\""
                + database
                + "\"],\"properties\":{\""
                + STATS_ENABLED_PROPERTY
                + "\":\""
                + value
                + "\"}}");
  }

  @Test
  void scanReadsEachDatabaseOnceAndKeepsExplicitValuesWhenAReadFails() throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext(
                "optimizer.catalog.uri=" + tables.url("/"),
                "optimizer.catalog.auth-token=test-token",
                "analyzer.ofd.enabled=true")) {
      TableStatsRepository stats = context.getBean(TableStatsRepository.class);
      TableOperationsRepository operations = context.getBean(TableOperationsRepository.class);
      when(stats.findDistinctDatabaseNames()).thenReturn(List.of("sales", "hr"));
      when(stats.find(eq(Optional.of("sales")), any(), any(), any()))
          .thenReturn(
              List.of(
                  table("orders")
                      .toBuilder()
                      .tableProperties(Map.of(OFD_ENABLED_PROPERTY, "true"))
                      .build()
                      .toRow(),
                  table("returns").toRow(),
                  table("opt_out")
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "false"))
                      .build()
                      .toRow()));
      when(stats.find(eq(Optional.of("hr")), any(), any(), any()))
          .thenReturn(
              List.of(
                  table("hr", "staff").toRow(),
                  table("hr", "payroll")
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "TRUE"))
                      .build()
                      .toRow()));
      Map<String, String> databaseValues = new ConcurrentHashMap<>(Map.of("sales", "True"));
      tables.setDispatcher(
          new Dispatcher() {
            @Override
            public MockResponse dispatch(RecordedRequest request) {
              String database = request.getPath().substring(request.getPath().lastIndexOf('/') + 1);
              return databaseValues.containsKey(database)
                  ? defaults(database, databaseValues.get(database))
                  : new MockResponse().setResponseCode(503);
            }
          });
      AnalyzerRunner runner = context.getBean(AnalyzerRunner.class);
      AnalyzeRequest scan = AnalyzeRequest.builder().build();
      runner.analyze(scan);
      RecordedRequest salesRead = tables.takeRequest(1, TimeUnit.SECONDS);
      assertThat(salesRead.getPath()).isEqualTo("/v1/openhouse/namespaces/sales");
      assertThat(salesRead.getHeader("Authorization")).isEqualTo("Bearer test-token");
      assertThat(tables.takeRequest(1, TimeUnit.SECONDS).getPath())
          .isEqualTo("/v1/openhouse/namespaces/hr");
      assertThat(tables.getRequestCount()).isEqualTo(2);
      verify(operations)
          .save(
              argThat(
                  row ->
                      row.getTableName().equals("orders")
                          && row.getOperationType() == OperationType.TABLE_STATS_COLLECTION));
      verify(operations)
          .save(
              argThat(
                  row ->
                      row.getTableName().equals("orders")
                          && row.getOperationType() == OperationType.ORPHAN_FILES_DELETION));
      verify(operations).save(argThat(row -> row.getTableName().equals("returns")));
      verify(operations).save(argThat(row -> row.getTableName().equals("payroll")));
      verify(operations, times(4)).save(any());

      databaseValues.put("sales", "false");
      runner.analyze(scan);
      assertThat(tables.getRequestCount()).isEqualTo(4);
      verify(operations, times(2)).save(argThat(row -> row.getTableName().equals("payroll")));
      verify(operations, times(6)).save(any());
    }
  }

  @Test
  void noDatabaseReadWhenNoSelectedAnalyzerUsesDatabaseValues() throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext(
                "optimizer.catalog.uri=" + tables.url("/"),
                "analyzer.stats.enabled=false",
                "analyzer.ofd.enabled=true")) {
      when(context.getBean(TableStatsRepository.class).find(any(), any(), any(), any()))
          .thenReturn(List.of(table("orders").toRow()));
      AnalyzerRunner runner = context.getBean(AnalyzerRunner.class);
      runner.analyze(AnalyzeRequest.builder().databaseName("sales").build());
      runner.analyze(AnalyzeRequest.builder().table(table("orders")).build());
      assertThat(tables.getRequestCount()).isZero();
    }
  }

  @Test
  void commitUsesDatabaseDefaultsWithoutPersistingThemAndSkipsTheReadForExplicitValues()
      throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext("optimizer.catalog.uri=" + tables.url("/"))) {
      AnalyzerRunner runner = context.getBean(AnalyzerRunner.class);
      TableOperationsRepository operations = context.getBean(TableOperationsRepository.class);
      TableDto orders = table("orders");
      tables.enqueue(defaults("sales", "true"));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      assertThat(tables.takeRequest(1, TimeUnit.SECONDS).getPath())
          .isEqualTo("/v1/openhouse/namespaces/sales");
      verify(operations).save(argThat(row -> row.getTableName().equals("orders")));
      assertThat(orders.withDatabaseProperties(Map.of(STATS_ENABLED_PROPERTY, "true")).toRow())
          .isEqualTo(orders.toRow());
      tables.enqueue(new MockResponse().setResponseCode(404));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      TableDto explicit =
          table("explicit")
              .toBuilder()
              .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "TRUE"))
              .build();
      runner.analyze(AnalyzeRequest.builder().table(explicit).build());
      assertThat(tables.getRequestCount()).isEqualTo(2);
      verify(operations).save(argThat(row -> row.getTableName().equals("explicit")));
      verify(operations, times(2)).save(any());
      tables.enqueue(new MockResponse().setResponseCode(503));
      runner.analyze(AnalyzeRequest.builder().table(orders).build());
      assertThat(tables.getRequestCount()).isEqualTo(3);
      verify(operations, times(2)).save(any());
    }
  }
}
