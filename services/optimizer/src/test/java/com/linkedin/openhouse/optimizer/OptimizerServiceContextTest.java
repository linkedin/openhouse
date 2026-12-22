package com.linkedin.openhouse.optimizer;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.analyzer.CadenceBasedOrphanFilesDeletionAnalyzer;
import com.linkedin.openhouse.optimizer.analyzer.CadenceBasedStatsCollectionAnalyzer;
import com.linkedin.openhouse.optimizer.analyzer.SnapshotExpirationAnalyzer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.TestPropertySource;

/** Validates the service's Spring application context: Flyway migrations and bean wiring. */
@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
class OptimizerServiceContextTest {

  @Autowired ApplicationContext context;

  @Test
  void statsCollectionAnalyzerEnabled_orphanFilesDeletionAndSnapshotExpirationDisabled_byDefault() {
    // Staged rollout: stats collection ships first (analyzer.stats.enabled default true); OFD and
    // SE are gated off (analyzer.ofd.enabled and analyzer.snapshot-expiration.enabled default
    // false) so their beans are not registered.
    assertThat(context.getBeansOfType(CadenceBasedStatsCollectionAnalyzer.class)).isNotEmpty();
    assertThat(context.getBeansOfType(CadenceBasedOrphanFilesDeletionAnalyzer.class)).isEmpty();
    assertThat(context.getBeansOfType(SnapshotExpirationAnalyzer.class)).isEmpty();
  }
}
