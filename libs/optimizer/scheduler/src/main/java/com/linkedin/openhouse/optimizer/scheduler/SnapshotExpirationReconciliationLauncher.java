package com.linkedin.openhouse.optimizer.scheduler;

import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.StringUtils;

/**
 * Launches the daily snapshot expiration reconciliation, one job per reconciled database ({@code *}
 * reconciles every database in one job).
 *
 * <p>Reconciled databases are those the optimizer owns for snapshot expiration plus those in
 * shadow: a shadow database is reconciled and audited, but the analyzer never queues its tables, so
 * the legacy scheduler keeps running it. Each job audits against the analyzer's deadline and
 * warning.
 */
@Slf4j
public class SnapshotExpirationReconciliationLauncher {
  static final String JOB_TYPE = "SNAPSHOT_EXPIRATION_RECONCILIATION";

  private final JobsServiceClient jobsClient;
  private final List<String> reconciledDatabases;
  private final String launchAccount;
  private final String resultsEndpoint;
  private final Duration deadline;
  private final Duration warning;

  /**
   * @throws IllegalArgumentException if databases are reconciled and {@code launchAccount} is blank
   */
  public SnapshotExpirationReconciliationLauncher(
      JobsServiceClient jobsClient,
      List<String> reconciledDatabases,
      String launchAccount,
      String resultsEndpoint,
      Duration deadline,
      Duration warning) {
    if (!reconciledDatabases.isEmpty() && !StringUtils.hasText(launchAccount)) {
      throw new IllegalArgumentException(
          "A launch account is required to reconcile " + reconciledDatabases);
    }
    this.jobsClient = jobsClient;
    this.reconciledDatabases = reconciledDatabases;
    this.launchAccount = launchAccount;
    this.resultsEndpoint = resultsEndpoint;
    this.deadline = deadline;
    this.warning = warning;
  }

  /** Launches one job per database. Returns the databases whose job was not accepted. */
  public List<String> launch(Instant now) {
    Map<String, Optional<String>> jobIdByDatabase =
        reconciledDatabases.stream()
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    database ->
                        jobsClient.launchForDatabases(
                            String.format(
                                "snapshot-expiration-reconciliation-%s-%d",
                                database.equals("*") ? "all" : database, now.toEpochMilli()),
                            JOB_TYPE,
                            launchAccount,
                            List.of(database),
                            resultsEndpoint,
                            deadline,
                            warning),
                    (first, second) -> first,
                    LinkedHashMap::new));
    log.info("Snapshot expiration reconciliation jobs by database: {}", jobIdByDatabase);
    return jobIdByDatabase.entrySet().stream()
        .filter(launched -> !launched.getValue().isPresent())
        .map(Map.Entry::getKey)
        .collect(Collectors.toList());
  }
}
