package com.linkedin.openhouse.optimizer.api.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class SnapshotExpirationControllerTest {

  @Autowired MockMvc mockMvc;

  @Test
  void recordedAssessmentIsReturnedAndAnOlderOneDoesNotReplaceIt() throws Exception {
    String tableUuid = UUID.randomUUID().toString();
    record(tableUuid, "2026-12-21T12:00:00Z", "2026-12-21T11:00:00Z")
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.expirableSince").value("2026-12-21T11:00:00Z"));

    record(tableUuid, "2026-12-21T10:00:00Z", "2026-12-21T09:00:00Z")
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.metadataUpdatedAt").value("2026-12-21T12:00:00Z"));

    mockMvc
        .perform(get("/v1/optimizer/snapshot-expiration/" + tableUuid))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.metadataUpdatedAt").value("2026-12-21T12:00:00Z"));
  }

  @Test
  void missingAssessmentReturns404() throws Exception {
    mockMvc
        .perform(get("/v1/optimizer/snapshot-expiration/" + UUID.randomUUID()))
        .andExpect(status().isNotFound());
  }

  private org.springframework.test.web.servlet.ResultActions record(
      String tableUuid, String metadataUpdatedAt, String expirableSince) throws Exception {
    String body =
        String.format(
            "{\"databaseName\":\"db1\",\"tableName\":\"tbl1\",\"snapshotExpiration\":"
                + "{\"metadataUpdatedAt\":\"%s\",\"assessedAt\":\"%s\",\"expirableSince\":\"%s\","
                + "\"retainedDeletes\":true}}",
            metadataUpdatedAt, metadataUpdatedAt, expirableSince);
    return mockMvc.perform(
        put("/v1/optimizer/snapshot-expiration/" + tableUuid)
            .contentType(MediaType.APPLICATION_JSON)
            .content(body));
  }
}
