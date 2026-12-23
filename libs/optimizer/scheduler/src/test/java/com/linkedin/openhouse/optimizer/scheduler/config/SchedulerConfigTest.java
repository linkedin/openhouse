package com.linkedin.openhouse.optimizer.scheduler.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import com.linkedin.openhouse.optimizer.scheduler.SchedulerRunner;
import com.linkedin.openhouse.optimizer.scheduler.account.DummyAccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import org.junit.jupiter.api.Test;

class SchedulerConfigTest {

  @Test
  void snapshotExpirationDisabledWithoutLaunchAccountRegistersOnlyTheOtherOperations()
      throws InvalidSchedulerConfigException {
    SchedulerRunner runner =
        new SchedulerConfig()
            .schedulerRunner(
                mock(TableOperationsRepository.class),
                mock(TableStatsRepository.class),
                mock(JobsServiceClient.class),
                new DummyAccountResolver(),
                "http://optimizer/operations",
                1_000_000L,
                50,
                1_000_000L,
                25,
                false,
                10L,
                50,
                "");

    assertThat(runner.getRegisteredOperationTypes())
        .containsExactlyInAnyOrder(
            OperationTypeDto.ORPHAN_FILES_DELETION, OperationTypeDto.TABLE_STATS_COLLECTION);
  }

  @Test
  void snapshotExpirationEnabledWithoutLaunchAccountIsRejected() {
    assertThatThrownBy(
            () ->
                new SchedulerConfig()
                    .schedulerRunner(
                        mock(TableOperationsRepository.class),
                        mock(TableStatsRepository.class),
                        mock(JobsServiceClient.class),
                        new DummyAccountResolver(),
                        "http://optimizer/operations",
                        1_000_000L,
                        50,
                        1_000_000L,
                        25,
                        true,
                        10L,
                        50,
                        ""))
        .isExactlyInstanceOf(InvalidSchedulerConfigException.class)
        .hasMessage(
            "optimizer.scheduler.snapshot-expiration.launch-account is required when snapshot"
                + " expiration is enabled");
  }

  @Test
  void snapshotExpirationWithMoreTablesPerBinThanOneJobAcceptsIsRejected() {
    assertThatThrownBy(
            () ->
                new SchedulerConfig()
                    .schedulerRunner(
                        mock(TableOperationsRepository.class),
                        mock(TableStatsRepository.class),
                        mock(JobsServiceClient.class),
                        new DummyAccountResolver(),
                        "http://optimizer/operations",
                        1_000_000L,
                        50,
                        1_000_000L,
                        25,
                        true,
                        10L,
                        201,
                        "se-launcher"))
        .isExactlyInstanceOf(InvalidSchedulerConfigException.class)
        .hasMessage(
            "optimizer.scheduler.snapshot-expiration.max-tables-per-bin is 201, above the 200"
                + " tables one snapshot expiration job accepts");
  }
}
