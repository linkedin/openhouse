package com.linkedin.openhouse.optimizer.scheduler;

import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Launches the daily snapshot expiration reconciliation, one job per reconciled database ({@code *}
 * reconciles every database in one job).
 *
 * <p>Reconciled databases are those the optimizer owns for snapshot expiration plus those in
 * shadow: a shadow database is reconciled and audited, but the analyzer never queues its tables, so
 * the legacy scheduler keeps running it.
 */
@Slf4j
@RequiredArgsConstructor
public class SnapshotExpirationReconciliationLauncher {
  static final String JOB_TYPE = "SNAPSHOT_EXPIRATION_RECONCILIATION";

  private final JobsServiceClient jobsClient;
  private final List<String> reconciledDatabases;
  private final String launchAccount;
  private final String resultsEndpoint;

  /** Launches one job per database. Returns the databases whose job was not accepted. */
  public List<String> launch(Instant now) {
    List<String> notLaunched =
        reconciledDatabases.stream()
            .filter(
                database ->
                    !jobsClient
                        .launchForDatabases(
                            String.format(
                                "snapshot-expiration-reconciliation-%s-%d",
                                database.equals("*") ? "all" : database, now.toEpochMilli()),
                            JOB_TYPE,
                            launchAccount,
                            List.of(database),
                            resultsEndpoint)
                        .isPresent())
            .collect(Collectors.toList());
    log.info(
        "Launched snapshot expiration reconciliation for {} of {} database(s); not launched: {}",
        reconciledDatabases.size() - notLaunched.size(),
        reconciledDatabases.size(),
        notLaunched);
    return notLaunched;
  }
}
