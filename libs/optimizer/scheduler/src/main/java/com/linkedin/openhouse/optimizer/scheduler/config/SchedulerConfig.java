package com.linkedin.openhouse.optimizer.scheduler.config;

import com.linkedin.openhouse.optimizer.binpack.FirstFitDecreasingBinPacker;
import com.linkedin.openhouse.optimizer.binpack.TableSizeBinItem;
import com.linkedin.openhouse.optimizer.binpack.TotalFilesBinItem;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import com.linkedin.openhouse.optimizer.scheduler.SchedulerRunner;
import com.linkedin.openhouse.optimizer.scheduler.SnapshotExpirationReconciliationLauncher;
import com.linkedin.openhouse.optimizer.scheduler.account.AccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.account.DummyAccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Duration;
import java.util.Arrays;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;

/**
 * Cross-cutting wiring (jobs-service client) plus the {@link SchedulerRunner} bean. Each operation
 * type's identity (type, packing strategy, item supplier) is composed in {@link #schedulerRunner};
 * the runner itself never names an operation type beyond the keys in its registry.
 */
@Configuration
public class SchedulerConfig {

  private static final long BYTES_PER_TERABYTE = 1_000_000_000_000L;

  @Value("${optimizer.scheduler.jobs.base-uri}")
  private String jobsBaseUri;

  @Value("${optimizer.scheduler.cluster-id}")
  private String clusterId;

  @Bean
  public WebClient jobsWebClient() {
    return WebClient.builder().baseUrl(jobsBaseUri).build();
  }

  @Bean
  public JobsServiceClient jobsServiceClient(WebClient jobsWebClient) {
    return new JobsServiceClient(jobsWebClient, clusterId);
  }

  /**
   * The daily snapshot expiration reconciliation over {@code reconciled-databases}: the databases
   * the optimizer owns for snapshot expiration plus those in shadow. It audits against the
   * analyzer's {@code snapshot-expiration.deadline-hours} and {@code warning-hours}.
   */
  @Bean
  public SnapshotExpirationReconciliationLauncher snapshotExpirationReconciliationLauncher(
      JobsServiceClient jobsClient,
      @Value("${optimizer.scheduler.snapshot-expiration.reconciled-databases:}")
          String reconciledDatabases,
      @Value("${optimizer.scheduler.snapshot-expiration.launch-account:}") String launchAccount,
      @Value("${optimizer.scheduler.results-endpoint}") String resultsEndpoint,
      @Value("${snapshot-expiration.deadline-hours:72}") long deadlineHours,
      @Value("${snapshot-expiration.warning-hours:48}") long warningHours) {
    return new SnapshotExpirationReconciliationLauncher(
        jobsClient,
        Arrays.stream(reconciledDatabases.split(","))
            .map(String::trim)
            .filter(database -> !database.isEmpty())
            .collect(Collectors.toList()),
        launchAccount,
        resultsEndpoint,
        Duration.ofHours(deadlineHours),
        Duration.ofHours(warningHours));
  }

  @Bean
  @ConditionalOnMissingBean(AccountResolver.class)
  public AccountResolver accountResolver() {
    return new DummyAccountResolver();
  }

  /**
   * Orphan files deletion: a {@link FirstFitDecreasingBinPacker} over {@link TotalFilesBinItem}.
   * Cost scales with file count — per-file list, manifest joins, and delete calls dominate
   * independent of file size.
   *
   * <p>Table stats collection: a {@link FirstFitDecreasingBinPacker} over {@link
   * TotalFilesBinItem}. Its Spark cost is driven by metadata cardinality — the job scans the
   * manifests, files, and all_entries metadata tables and collects them to the driver, so work
   * scales with file count, not table byte size (a few huge files are cheap; millions of tiny files
   * are expensive). Many low-file tables share one job (up to {@code max-tables-per-bin}, default
   * 25), while any table with more than {@code max-files-per-bin} files lands in a job of its own.
   *
   * <p>Snapshot expiration, when enabled: a {@link FirstFitDecreasingBinPacker} over {@link
   * TableSizeBinItem}, packing tables by current data size up to {@code max-terabytes-per-bin}
   * (decimal terabytes, default 10) and {@code max-tables-per-bin}. A table at or above the cap, or
   * of unknown size, runs alone. Every job launches under {@code launch-account}, so a table
   * without {@code openhouse.tableCreator} is still scheduled.
   */
  @Bean
  public SchedulerRunner schedulerRunner(
      TableOperationsRepository operationsRepo,
      TableStatsRepository statsRepo,
      JobsServiceClient jobsClient,
      AccountResolver accountResolver,
      @Value("${optimizer.scheduler.results-endpoint}") String resultsEndpoint,
      @Value("${optimizer.scheduler.ofd.max-files-per-bin}") long ofdMaxFilesPerBin,
      @Value("${optimizer.scheduler.ofd.max-tables-per-bin}") int ofdMaxTablesPerBin,
      @Value("${optimizer.scheduler.stats.max-files-per-bin}") long statsMaxFilesPerBin,
      @Value("${optimizer.scheduler.stats.max-tables-per-bin}") int statsMaxTablesPerBin,
      @Value("${optimizer.scheduler.snapshot-expiration.enabled:false}")
          boolean snapshotExpirationEnabled,
      @Value("${optimizer.scheduler.snapshot-expiration.max-terabytes-per-bin:10}")
          long snapshotExpirationMaxTerabytesPerBin,
      @Value("${optimizer.scheduler.snapshot-expiration.max-tables-per-bin:50}")
          int snapshotExpirationMaxTablesPerBin,
      @Value("${optimizer.scheduler.snapshot-expiration.launch-account:}")
          String snapshotExpirationLaunchAccount) {
    SchedulerRunner runner =
        new SchedulerRunner(operationsRepo, statsRepo, jobsClient, accountResolver, resultsEndpoint)
            .registerOperation(
                OperationTypeDto.ORPHAN_FILES_DELETION,
                FirstFitDecreasingBinPacker.<TotalFilesBinItem>builder()
                    .binItemSupplier(TotalFilesBinItem::new)
                    .maxWeightPerBin(ofdMaxFilesPerBin)
                    .maxItemsPerBin(ofdMaxTablesPerBin)
                    .build())
            .registerOperation(
                OperationTypeDto.TABLE_STATS_COLLECTION,
                FirstFitDecreasingBinPacker.<TotalFilesBinItem>builder()
                    .binItemSupplier(TotalFilesBinItem::new)
                    .maxWeightPerBin(statsMaxFilesPerBin)
                    .maxItemsPerBin(statsMaxTablesPerBin)
                    .build());
    if (!snapshotExpirationEnabled) {
      return runner;
    }
    long maxBytesPerBin = snapshotExpirationMaxTerabytesPerBin * BYTES_PER_TERABYTE;
    return runner.registerOperation(
        OperationTypeDto.SNAPSHOT_EXPIRATION,
        FirstFitDecreasingBinPacker.<TableSizeBinItem>builder()
            .binItemSupplier(() -> new TableSizeBinItem(maxBytesPerBin))
            .maxWeightPerBin(maxBytesPerBin)
            .maxItemsPerBin(snapshotExpirationMaxTablesPerBin)
            .build(),
        snapshotExpirationLaunchAccount);
  }
}
