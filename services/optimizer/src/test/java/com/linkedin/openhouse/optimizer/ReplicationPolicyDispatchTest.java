package com.linkedin.openhouse.optimizer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.api.controller.ReplicationPolicyController;
import com.linkedin.openhouse.optimizer.api.controller.ReplicationPolicyController.ReplicationPolicyChange;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.scheduler.ReplicationScheduler;
import com.linkedin.openhouse.optimizer.scheduler.client.ReplicationTaskLauncher;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest(properties = "optimizer.replication.enabled=true")
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
class ReplicationPolicyDispatchTest {
  @Autowired ReplicationPolicyController controller;
  @Autowired ReplicationScheduler scheduler;
  @Autowired JdbcTemplate jdbc;
  @MockBean ReplicationTaskLauncher launcher;

  @Test
  void analyzesBeforeSubmittingAndIgnoresReplayedOrSupersededChanges() {
    String tableUuid = UUID.randomUUID().toString();
    String otherUuid = UUID.randomUUID().toString();
    for (String uuid : new String[] {tableUuid, otherUuid}) {
      jdbc.update(
          "INSERT INTO table_operations "
              + "(id,table_uuid,database_name,table_name,operation_type,status,created_at) "
              + "VALUES (?,?, 'db','test',?,'PENDING',CURRENT_TIMESTAMP)",
          UUID.randomUUID().toString(),
          uuid,
          uuid.equals(tableUuid) ? "ORPHAN_FILES_DELETION" : "REPLICATION");
    }
    ReplicationPolicyChange event = new ReplicationPolicyChange();
    event.setDatabaseName("db");
    event.setTableName("test");
    event.setTableProperties(Map.of("openhouse.tableType", "PRIMARY_TABLE"));
    event.setDestinations(Map.of("dest-a", "12H", "dest-b", "1D"));
    when(launcher.submit(any()))
        .thenAnswer(
            call -> {
              TableOperationDto op = call.getArgument(0);
              assertThat(
                      jdbc.queryForObject(
                          "SELECT status FROM table_operations WHERE id=?",
                          String.class,
                          op.getId()))
                  .isEqualTo("SCHEDULING");
              return "run-" + op.getReplicationDestination();
            });
    controller.applyReplicationPolicy(tableUuid, 3, event);
    controller.applyReplicationPolicy(tableUuid, 3, event);
    controller.applyReplicationPolicy(tableUuid, 2, event);
    verify(launcher, times(2)).submit(any());
    assertThat(
            jdbc.queryForList(
                "SELECT job_id FROM table_operations WHERE table_uuid=? AND status='SCHEDULED'",
                String.class,
                tableUuid))
        .containsExactlyInAnyOrder("run-dest-a", "run-dest-b");
    assertThat(
            jdbc.queryForObject(
                "SELECT COUNT(*) FROM table_operations WHERE table_uuid IN (?,?) AND status='PENDING'",
                Integer.class,
                tableUuid,
                otherUuid))
        .isEqualTo(2);
  }

  @Test
  void recoversAnAmbiguousSubmissionWithTheOriginalOperationIdentity() {
    String uuid = UUID.randomUUID().toString();
    ReplicationPolicyChange event = new ReplicationPolicyChange();
    event.setDatabaseName("db");
    event.setTableName("retry");
    event.setTableProperties(Map.of("openhouse.tableType", "PRIMARY_TABLE"));
    event.setDestinations(Map.of("dest", "12H"));
    when(launcher.submit(any()))
        .thenThrow(new IllegalStateException("Lost acceptance response"))
        .thenReturn("existing-run");
    controller.applyReplicationPolicy(uuid, 1, event);
    String id =
        jdbc.queryForObject(
            "SELECT id FROM table_operations WHERE table_uuid=? AND status='PENDING'",
            String.class,
            uuid);
    jdbc.update(
        "UPDATE table_operations SET created_at=TIMESTAMPADD(MINUTE,-2,CURRENT_TIMESTAMP) WHERE id=?",
        id);
    scheduler.retryPendingBefore(Instant.now().minusSeconds(60));
    assertThat(
            jdbc.queryForObject(
                "SELECT job_id FROM table_operations WHERE id=? AND status='SCHEDULED'",
                String.class,
                id))
        .isEqualTo("existing-run");
  }
}
