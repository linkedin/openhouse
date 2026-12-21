package com.linkedin.openhouse.optimizer.service;

import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.scheduler.ReplicationScheduler;
import com.linkedin.openhouse.optimizer.scheduler.client.ReplicationTaskLauncher;
import java.time.Instant;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "optimizer.replication.enabled", havingValue = "true")
public class ReplicationSchedulerConfig {
  @Bean
  public ReplicationScheduler replicationScheduler(
      TableOperationsRepository operations,
      ReplicationTaskLauncher launcher,
      TransactionTemplate transactions) {
    return new ReplicationScheduler(operations, launcher, transactions);
  }

  @Bean
  public ReplicationRecovery replicationRecovery(ReplicationScheduler scheduler) {
    return new ReplicationRecovery(scheduler);
  }

  public static class ReplicationRecovery {
    private final ReplicationScheduler scheduler;

    ReplicationRecovery(ReplicationScheduler scheduler) {
      this.scheduler = scheduler;
    }

    @Scheduled(initialDelay = 60000, fixedDelay = 60000)
    public void recoverPendingSubmissions() {
      scheduler.retryPendingBefore(Instant.now().minusSeconds(60));
    }
  }
}
