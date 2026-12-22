package com.linkedin.openhouse.optimizer.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class SnapshotExpirationReconciliationLauncherTest {

  @Test
  void launchesOneJobPerDatabaseAndReturnsThoseNotAccepted() {
    JobsServiceClient jobsClient = mock(JobsServiceClient.class);
    when(jobsClient.launchForDatabases(
            anyString(),
            eq("SNAPSHOT_EXPIRATION_RECONCILIATION"),
            eq("svc-openhouse"),
            eq(List.of("db1")),
            eq("http://optimizer"),
            eq(Duration.ofHours(48)),
            eq(Duration.ofHours(24))))
        .thenReturn(Optional.of("job-1"));
    when(jobsClient.launchForDatabases(
            anyString(),
            eq("SNAPSHOT_EXPIRATION_RECONCILIATION"),
            eq("svc-openhouse"),
            eq(List.of("db2")),
            eq("http://optimizer"),
            eq(Duration.ofHours(48)),
            eq(Duration.ofHours(24))))
        .thenReturn(Optional.empty());

    List<String> notLaunched =
        new SnapshotExpirationReconciliationLauncher(
                jobsClient,
                List.of("db1", "db2"),
                "svc-openhouse",
                "http://optimizer",
                Duration.ofHours(48),
                Duration.ofHours(24))
            .launch(Instant.parse("2026-12-21T12:00:00Z"));

    assertThat(notLaunched).containsExactly("db2");
  }

  @Test
  void reconcilingWithoutALaunchAccountIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new SnapshotExpirationReconciliationLauncher(
                mock(JobsServiceClient.class),
                List.of("db1"),
                "",
                "http://optimizer",
                Duration.ofHours(72),
                Duration.ofHours(48)));
  }
}
