package com.linkedin.openhouse.optimizer.analyzer;

import static com.linkedin.openhouse.optimizer.analyzer.CadenceBasedStatsCollectionAnalyzer.STATS_ENABLED_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.model.TableDto;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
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
    context.register(
        OptimizerCatalogConfiguration.class, CadenceBasedStatsCollectionAnalyzer.class);
    context.refresh();
    return context;
  }

  @Test
  void withoutACatalogOnlyExplicitTableSettingsEnableCollection() {
    try (AnnotationConfigApplicationContext context = optimizerContext()) {
      CadenceBasedStatsCollectionAnalyzer analyzer =
          context.getBean(CadenceBasedStatsCollectionAnalyzer.class);
      TableDto table = TableDto.builder().databaseName("sales").tableId("orders").build();
      assertThat(analyzer.isEnabled(table)).isFalse();
      assertThat(
              analyzer.isEnabled(
                  table
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "true"))
                      .build()))
          .isTrue();
    }
  }

  @Test
  void tablesShareOneStatsLookupEvenWhenTheirDatabaseHasThousandsOfOtherProperties()
      throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext("optimizer.catalog.uri=" + tables.url("/"))) {
      CadenceBasedStatsCollectionAnalyzer analyzer =
          context.getBean(CadenceBasedStatsCollectionAnalyzer.class);
      String unrelatedProperties =
          IntStream.range(0, 4097)
              .mapToObj(index -> "\"property" + index + "\":\"value\"")
              .collect(Collectors.joining(","));
      tables.enqueue(
          new MockResponse()
              .setHeader("Content-Type", "application/json")
              .setBody(
                  "{\"namespace\":[\"sales\"],\"properties\":{\""
                      + STATS_ENABLED_PROPERTY
                      + "\":\"true\","
                      + unrelatedProperties
                      + "}}"));
      tables.enqueue(new MockResponse().setResponseCode(503));

      TableDto first = TableDto.builder().databaseName("sales").tableId("orders").build();
      assertThat(analyzer.isEnabled(first)).isTrue();
      assertThat(analyzer.isEnabled(first.toBuilder().tableId("returns").build())).isTrue();
      assertThat(tables.getRequestCount()).isOne();
    }
  }

  @Test
  void tablesInheritOnlyTheirOwnDatabaseDefaultUnlessTheyOverrideIt() throws Exception {
    try (MockWebServer tables = new MockWebServer();
        AnnotationConfigApplicationContext context =
            optimizerContext(
                "optimizer.catalog.uri=" + tables.url("/"),
                "optimizer.catalog.auth-token=test-token")) {
      CadenceBasedStatsCollectionAnalyzer analyzer =
          context.getBean(CadenceBasedStatsCollectionAnalyzer.class);
      TableDto first = TableDto.builder().databaseName("sales").tableId("orders").build();
      TableDto second = first.toBuilder().tableId("returns").build();
      assertThat(
              analyzer.isEnabled(
                  first
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "false"))
                      .build()))
          .isFalse();
      assertThat(tables.getRequestCount()).isZero();

      tables.enqueue(
          new MockResponse()
              .setHeader("Content-Type", "application/json")
              .setBody(
                  "{\"namespace\":[\"sales\"],\"properties\":{\"maintenance.optimizer.stats.enabled\":\"True\"}}"));
      assertThat(analyzer.isEnabled(first)).isTrue();
      assertThat(analyzer.isEnabled(second)).isTrue();
      RecordedRequest request = tables.takeRequest(1, TimeUnit.SECONDS);
      assertThat(request.getPath()).isEqualTo("/v1/catalog-openhouse/namespaces/sales");
      assertThat(request.getHeader("Authorization")).isEqualTo("Bearer test-token");
      assertThat(tables.getRequestCount()).isOne();

      tables.enqueue(new MockResponse().setResponseCode(404));
      assertThat(analyzer.isEnabled(first.toBuilder().databaseName("missing").build())).isFalse();
      tables.enqueue(new MockResponse().setResponseCode(503));
      TableDto unavailable = first.toBuilder().databaseName("unavailable").build();
      assertThat(analyzer.isEnabled(unavailable)).isFalse();
      assertThat(
              analyzer.isEnabled(
                  unavailable
                      .toBuilder()
                      .tableProperties(Map.of(STATS_ENABLED_PROPERTY, "TRUE"))
                      .build()))
          .isTrue();
      assertThat(tables.getRequestCount()).isEqualTo(3);
    }
  }
}
