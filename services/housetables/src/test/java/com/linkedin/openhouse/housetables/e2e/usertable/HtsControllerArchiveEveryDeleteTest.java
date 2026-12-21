package com.linkedin.openhouse.housetables.e2e.usertable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.linkedin.openhouse.common.test.cluster.PropertyOverrideContextInitializer;
import com.linkedin.openhouse.housetables.api.handler.OpenHouseUserTableHtsApiHandler;
import com.linkedin.openhouse.housetables.e2e.HtsDatabaseTestBase;
import com.linkedin.openhouse.housetables.e2e.SpringHtsTestApplication;
import com.linkedin.openhouse.housetables.e2e.fixture.UserTableRawSeeder;
import com.linkedin.openhouse.housetables.model.SoftDeletedUserTableRow;
import com.linkedin.openhouse.housetables.model.TestHouseTableModelConstants.TestTuple;
import com.linkedin.openhouse.housetables.model.UserTableRow;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.SoftDeletedUserTableHtsJdbcRepository;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.UserTableHtsJdbcRepository;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;

/**
 * Runs HTS with {@code housetables.soft-delete.archive-every-delete=true}, so the property binding
 * and the delete handler are tested together over HTTP.
 */
@SpringBootTest(classes = SpringHtsTestApplication.class)
@ContextConfiguration(initializers = PropertyOverrideContextInitializer.class)
@TestPropertySource(properties = {"housetables.soft-delete.archive-every-delete=true"})
@AutoConfigureMockMvc
public class HtsControllerArchiveEveryDeleteTest extends HtsDatabaseTestBase {

  @Autowired MockMvc mvc;

  @Autowired UserTableRawSeeder userTableRawSeeder;

  @Autowired UserTableHtsJdbcRepository htsJdbcRepository;

  @Autowired SoftDeletedUserTableHtsJdbcRepository softDeletedHtsJdbcRepository;

  @Test
  public void testHardDeleteReturnsTheDeletedAtMsOfAnExpiredCopy() throws Exception {
    UserTableRow table = new TestTuple(0, 90).get_userTableRow();
    String databaseId = table.getDatabaseId();
    String tableId = table.getTableId();
    userTableRawSeeder.seedLegacyRow(table);

    String header =
        mvc.perform(
                MockMvcRequestBuilders.delete("/hts/tables")
                    .param("databaseId", databaseId)
                    .param("tableId", tableId))
            .andExpect(status().isNoContent())
            .andReturn()
            .getResponse()
            .getHeader(OpenHouseUserTableHtsApiHandler.DELETED_AT_MS_HEADER);

    assertThat(header).isNotNull();
    long deletedAtMs = Long.parseLong(header);
    Optional<SoftDeletedUserTableRow> copy =
        softDeletedHtsJdbcRepository.findByDatabaseIdTableIdDeletedAt(
            databaseId, tableId, deletedAtMs);
    assertThat(copy).isPresent();
    assertThat(copy.get().getPurgeAfterMs()).isEqualTo(deletedAtMs);
    assertThat(copy.get().getMetadataLocation()).isEqualTo(table.getMetadataLocation());
    assertThat(
            htsJdbcRepository.findTableByDatabaseIdIgnoreCaseAndTableIdIgnoreCase(
                databaseId, tableId))
        .isEmpty();

    softDeletedHtsJdbcRepository.deleteAllByDatabaseIdTableId(databaseId, tableId);
  }

  @Test
  public void testSoftDeletedListShowsASoftDeleteButNotTheCopyOfAHardDelete() throws Exception {
    UserTableRow softDeleted = new TestTuple(1, 91).get_userTableRow();
    UserTableRow hardDeleted = new TestTuple(2, 91).get_userTableRow();
    String databaseId = softDeleted.getDatabaseId();
    userTableRawSeeder.seedLegacyRow(softDeleted);
    userTableRawSeeder.seedLegacyRow(hardDeleted);
    mvc.perform(
            MockMvcRequestBuilders.delete("/v1/hts/tables")
                .param("databaseId", databaseId)
                .param("tableId", softDeleted.getTableId())
                .param("isSoftDelete", "true"))
        .andExpect(status().isNoContent());
    mvc.perform(
            MockMvcRequestBuilders.delete("/hts/tables")
                .param("databaseId", databaseId)
                .param("tableId", hardDeleted.getTableId()))
        .andExpect(status().isNoContent())
        .andExpect(header().exists(OpenHouseUserTableHtsApiHandler.DELETED_AT_MS_HEADER));

    mvc.perform(
            MockMvcRequestBuilders.get("/hts/tables/querySoftDeleted")
                .param("databaseId", databaseId))
        .andExpect(status().isOk())
        .andExpect(
            jsonPath("$.pageResults.content[*].tableId", contains(softDeleted.getTableId())));
    mvc.perform(
            MockMvcRequestBuilders.get("/hts/tables/querySoftDeleted")
                .param("databaseId", databaseId)
                .param("purgeAfterMs", String.valueOf(Long.MAX_VALUE)))
        .andExpect(status().isOk())
        .andExpect(
            jsonPath("$.pageResults.content[*].tableId", contains(softDeleted.getTableId())));

    softDeletedHtsJdbcRepository.deleteAllByDatabaseIdTableId(databaseId, softDeleted.getTableId());
    softDeletedHtsJdbcRepository.deleteAllByDatabaseIdTableId(databaseId, hardDeleted.getTableId());
  }
}
