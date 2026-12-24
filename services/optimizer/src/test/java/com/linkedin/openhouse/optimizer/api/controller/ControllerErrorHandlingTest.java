package com.linkedin.openhouse.optimizer.api.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.linkedin.openhouse.optimizer.db.OperationType;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsHistoryRepository;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.service.OptimizerDataService;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Exercises what the controllers own: server-side validation on {@code updateOperation} (path/body
 * mismatch, missing fields) and 404s on missing rows. Assertions are status-code-only: MockMvc does
 * not trigger Spring's error-dispatch to {@code BasicErrorController}, so the response body of a
 * {@link org.springframework.web.server.ResponseStatusException} is empty in tests even though it
 * is populated in production (with {@code server.error.include-message=always}). Framework-level
 * 4xx (missing query param, malformed JSON, etc.) is left to Spring's defaults and not asserted.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class ControllerErrorHandlingTest {

  @Autowired MockMvc mockMvc;
  @Autowired TableOperationsRepository operationsRepository;
  @Autowired TableMetricsRepository metricsRepository;
  @Autowired TableOperationsHistoryRepository historyRepository;
  @Autowired OptimizerDataService service;

  @Test
  void updateOperation_notFound_returns404() throws Exception {
    String id = UUID.randomUUID().toString();
    String body = String.format("{\"operationId\":\"%s\",\"status\":\"SUCCESS\"}", id);
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + id + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isNotFound());
  }

  @Test
  void updateOperation_pathBodyMismatch_returns400() throws Exception {
    String pathId = UUID.randomUUID().toString();
    String bodyId = UUID.randomUUID().toString();
    String body = String.format("{\"operationId\":\"%s\",\"status\":\"SUCCESS\"}", bodyId);
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + pathId + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isBadRequest());
  }

  @Test
  void updateOperation_missingOperationId_returns400() throws Exception {
    String pathId = UUID.randomUUID().toString();
    String body = "{\"status\":\"SUCCESS\"}";
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + pathId + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isBadRequest());
  }

  @Test
  void updateOperation_missingStatus_returns400() throws Exception {
    String id = UUID.randomUUID().toString();
    String body = String.format("{\"operationId\":\"%s\"}", id);
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + id + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isBadRequest());
  }

  @Test
  void getTableOperation_notFound_returns404() throws Exception {
    String id = UUID.randomUUID().toString();
    mockMvc.perform(get("/v1/optimizer/operations/" + id)).andExpect(status().isNotFound());
  }

  @Test
  void getTableStats_notFound_returns404() throws Exception {
    String uuid = UUID.randomUUID().toString();
    mockMvc.perform(get("/v1/optimizer/stats/" + uuid)).andExpect(status().isNotFound());
  }

  @Test
  void updateOperation_happyPath_returns201() throws Exception {
    String id = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(id)
            .tableUuid(UUID.randomUUID().toString())
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationType.ORPHAN_FILES_DELETION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("job-x")
            .build());
    String body = String.format("{\"operationId\":\"%s\",\"status\":\"SUCCESS\"}", id);
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + id + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.status").value("SUCCESS"));
    mockMvc
        .perform(get("/v1/optimizer/operations/" + id))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.status").value("SCHEDULED"))
        .andExpect(jsonPath("$.outcome").value("SUCCESS"))
        .andExpect(jsonPath("$.completedAt").exists());
  }

  @Test
  @Transactional(propagation = Propagation.NOT_SUPPORTED)
  void updateOperation_replayReturnsTheOriginalResponseAndMetrics() throws Exception {
    String id = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(id)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("job-obs")
            .build());
    String body =
        String.format(
            "{\"operationId\":\"%s\",\"status\":\"SUCCESS\","
                + "\"metrics\":[{\"metric\":\"due_at\",\"value\":null,\"unit\":\"epoch_ms\"}]}",
            id);
    try {
      String path = "/v1/optimizer/operations/" + id + "/update";
      String first =
          mockMvc
              .perform(post(path).contentType(MediaType.APPLICATION_JSON).content(body))
              .andExpect(status().isCreated())
              .andExpect(jsonPath("$.status").value("SUCCESS"))
              .andReturn()
              .getResponse()
              .getContentAsString();
      String replay =
          String.format(
              "{\"operationId\":\"%s\",\"status\":\"FAILED\",\"failureReason\":\"late\"}", id);
      mockMvc
          .perform(post(path).contentType(MediaType.APPLICATION_JSON).content(replay))
          .andExpect(status().isCreated())
          .andExpect(content().json(first, true));
      assertThat(metricsRepository.findByTableUuid(tableUuid))
          .singleElement()
          .satisfies(
              row -> {
                assertThat(row.getMetric()).isEqualTo("due_at");
                assertThat(row.getUnit()).isEqualTo("epoch_ms");
                assertThat(row.getValue()).isNull();
              });
    } finally {
      historyRepository.findById(id).ifPresent(historyRepository::delete);
      service.deleteTableData(tableUuid);
    }
  }

  @Test
  void updateOperation_invalidOrOversizedMetricsAreDroppedWithoutFailingStateAdvance()
      throws Exception {
    String id = UUID.randomUUID().toString();
    String tableUuid = UUID.randomUUID().toString();
    operationsRepository.save(
        TableOperationsRow.builder()
            .id(id)
            .tableUuid(tableUuid)
            .databaseName("db1")
            .tableName("tbl1")
            .operationType(OperationType.TABLE_STATS_COLLECTION)
            .status(com.linkedin.openhouse.optimizer.db.OperationStatus.SCHEDULED)
            .createdAt(Instant.now())
            .scheduledAt(Instant.now())
            .jobId("job-obs")
            .build());
    String tooLongMetric = "m".repeat(65);
    String tooLongUnit = "u".repeat(17);
    String body =
        String.format(
            "{\"operationId\":\"%s\",\"status\":\"SUCCESS\",\"metrics\":["
                + "{\"metric\":\" \",\"value\":0.0,\"unit\":\"ms\"},"
                + "{\"metric\":\"due_bytes\",\"value\":0.0},"
                + "{\"metric\":\"%s\",\"value\":1.0,\"unit\":\"ms\"},"
                + "{\"metric\":\"due_bytes\",\"value\":1.0,\"unit\":\"%s\"},"
                + "{\"metric\":\"due_at\",\"value\":0.0,\"unit\":\"epoch_ms\"}"
                + "]}",
            id, tooLongMetric, tooLongUnit);
    mockMvc
        .perform(
            post("/v1/optimizer/operations/" + id + "/update")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body))
        .andExpect(status().isCreated())
        .andExpect(jsonPath("$.status").value("SUCCESS"));
    assertThat(metricsRepository.findByTableUuid(tableUuid))
        .singleElement()
        .satisfies(
            row -> {
              assertThat(row.getMetric()).isEqualTo("due_at");
              assertThat(row.getUnit()).isEqualTo("epoch_ms");
              assertThat(row.getValue()).isEqualTo(0.0);
            });
  }
}
