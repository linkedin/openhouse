package com.linkedin.openhouse.optimizer.scheduler.config;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import com.linkedin.openhouse.optimizer.scheduler.account.DummyAccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import org.junit.jupiter.api.Test;

class SchedulerConfigTest {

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
}
