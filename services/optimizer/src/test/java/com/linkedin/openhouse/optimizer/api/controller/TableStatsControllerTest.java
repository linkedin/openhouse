package com.linkedin.openhouse.optimizer.api.controller;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.linkedin.openhouse.optimizer.analyzer.AnalyzerRunner;
import java.util.UUID;
import javax.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class TableStatsControllerTest {

  @Autowired MockMvc mockMvc;
  @Autowired EntityManager entityManager;

  // Mock the analyzer that each upsert triggers, so these tests cover the stats API alone.
  @MockBean AnalyzerRunner analyzerRunner;

  @Test
  void upsertTableStats_storesSnapshotsAndRefsFromTheRequest() throws Exception {
    String tableUuid = UUID.randomUUID().toString();

    mockMvc
        .perform(
            put("/v1/optimizer/stats/" + tableUuid)
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"databaseName\":\"db1\",\"tableName\":\"tbl1\","
                        + "\"snapshots\":["
                        + "{\"snapshotId\":1,\"committedAt\":\"2026-12-21T12:00:00Z\","
                        + "\"operation\":\"append\",\"addedDataFiles\":2,\"deletedDataFiles\":3,"
                        + "\"addedRecords\":4,\"deletedRecords\":5,\"addedDeleteFiles\":6,"
                        + "\"removedDeleteFiles\":7},"
                        + "{\"snapshotId\":8,\"parentId\":1,\"committedAt\":\"2026-12-22T12:00:00Z\"}],"
                        + "\"refs\":["
                        + "{\"name\":\"audit\",\"snapshotId\":1,\"branch\":false,"
                        + "\"maxRefAgeMillis\":604800000},"
                        + "{\"name\":\"main\",\"snapshotId\":8,\"branch\":true,"
                        + "\"maxSnapshotAgeMillis\":259200000,\"minSnapshotsToKeep\":2}]}"))
        .andExpect(status().isNoContent())
        .andExpect(content().string(""));
    // Read the row back from MySQL rather than from the persistence context.
    entityManager.flush();
    entityManager.clear();

    mockMvc
        .perform(get("/v1/optimizer/stats/" + tableUuid))
        .andExpect(status().isOk())
        .andExpect(
            content()
                .json(
                    "{\"snapshots\":["
                        + "{\"snapshotId\":1,\"parentId\":null,\"committedAt\":\"2026-12-21T12:00:00Z\","
                        + "\"operation\":\"append\",\"addedDataFiles\":2,\"deletedDataFiles\":3,"
                        + "\"addedRecords\":4,\"deletedRecords\":5,\"addedDeleteFiles\":6,"
                        + "\"removedDeleteFiles\":7},"
                        + "{\"snapshotId\":8,\"parentId\":1,\"committedAt\":\"2026-12-22T12:00:00Z\","
                        + "\"operation\":null,\"addedDataFiles\":0,\"deletedDataFiles\":0,"
                        + "\"addedRecords\":0,\"deletedRecords\":0,\"addedDeleteFiles\":0,"
                        + "\"removedDeleteFiles\":0}],"
                        + "\"refs\":["
                        + "{\"name\":\"audit\",\"snapshotId\":1,\"branch\":false,"
                        + "\"maxRefAgeMillis\":604800000,\"maxSnapshotAgeMillis\":null,"
                        + "\"minSnapshotsToKeep\":null},"
                        + "{\"name\":\"main\",\"snapshotId\":8,\"branch\":true,"
                        + "\"maxRefAgeMillis\":null,\"maxSnapshotAgeMillis\":259200000,"
                        + "\"minSnapshotsToKeep\":2}]}"));
  }

  @Test
  void upsertTableStats_requestWithoutSnapshotsAndRefs_storesEmptyLists() throws Exception {
    String tableUuid = UUID.randomUUID().toString();

    mockMvc
        .perform(
            put("/v1/optimizer/stats/" + tableUuid)
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"databaseName\":\"db1\",\"tableName\":\"tbl1\"}"))
        .andExpect(status().isNoContent());
    // Read the row back from MySQL rather than from the persistence context.
    entityManager.flush();
    entityManager.clear();

    mockMvc
        .perform(get("/v1/optimizer/stats/" + tableUuid))
        .andExpect(status().isOk())
        .andExpect(content().json("{\"snapshots\":[],\"refs\":[]}"));
  }
}
