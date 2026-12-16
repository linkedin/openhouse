package com.linkedin.openhouse.optimizer.analyzer;

import static com.linkedin.openhouse.javaclient.OpenHouseCatalog.getEffectiveTableProperty;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.linkedin.openhouse.javaclient.OpenHouseCatalog;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableOperationsHistoryDto;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.exceptions.ValidationException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Decides when to schedule a Table-Stats-Collection run for a table.
 *
 * <p>Stats collection refreshes the per-table snapshot/size metrics the optimizer relies on. It is
 * cheap but not free, so it runs on a per-table cadence rather than on every commit.
 *
 * <h2>When stats collection fires for a table</h2>
 *
 * All of the following must be true:
 *
 * <ol>
 *   <li><b>Opt-in.</b> The table sets {@code maintenance.optimizer.stats.enabled=true} or inherits
 *       that value from its database. An explicit table value takes precedence.
 *   <li><b>No <i>live</i> operation already in flight.</b> If the table has a non-CANCELED
 *       operation row — PENDING or in-progress (SCHEDULING/SCHEDULED) — the scheduler owns it and
 *       the analyzer stays out. A CANCELED row does not block. <b>Exception (deadline):</b> a
 *       SCHEDULING/SCHEDULED row whose job has not reached a terminal state within {@code
 *       stats.stale-timeout-hours} (default 3h) is treated as dead (hung/missed callback) and no
 *       longer blocks, so the table is rescheduled instead of wedged. Stats biases toward an extra
 *       job (short deadline) since collection is idempotent.
 *   <li><b>Cadence elapsed since the last completed run.</b>
 *       <ul>
 *         <li>If the table has <i>no</i> prior history, schedule immediately.
 *         <li>If the most recent run {@code SUCCESS}, wait {@code stats.success-retry-hours}
 *             (default 24h) after its {@code completedAt} before collecting again.
 *         <li>If the most recent run {@code FAILED}, retry after {@code stats.failure-retry-hours}
 *             (default 1h) — shorter than the 24h success cadence so a failed collection recovers
 *             sooner without waiting out the full success interval.
 *       </ul>
 * </ol>
 *
 * <p>All scheduling intervals are configurable via {@code application.properties}.
 *
 * <p><b>Global toggle.</b> Registered as a bean unless {@code analyzer.stats.enabled=false} (on by
 * default). This deployment-wide flag is distinct from the per-table opt-in property {@code
 * maintenance.optimizer.stats.enabled}.
 */
@Component
@Slf4j
@ConditionalOnProperty(name = "analyzer.stats.enabled", havingValue = "true", matchIfMissing = true)
public class CadenceBasedStatsCollectionAnalyzer implements OperationAnalyzer {

  static final String STATS_ENABLED_PROPERTY = "maintenance.optimizer.stats.enabled";

  private final CadencePolicy cadencePolicy;
  private final Optional<LoadingCache<String, Map<String, String>>> databaseDefaults;

  public CadenceBasedStatsCollectionAnalyzer(
      @Value("${stats.success-retry-hours:24}") long successRetryHours,
      @Value("${stats.failure-retry-hours:1}") long failureRetryHours,
      @Value("${stats.stale-timeout-hours:3}") long staleTimeoutHours,
      @Value("${stats.failure-streak-threshold:3}") int failureStreakThreshold,
      @Value("${stats.failure-backoff-max-hours:24}") long failureBackoffMaxHours,
      @Value("${optimizer.namespace.uri:}") String namespaceUri,
      @Value("${optimizer.namespace.auth-token:}") String token,
      @Value("${optimizer.namespace.trust-store:}") String trustStore) {
    // Stats collection is idempotent and does not mutate the table, so it biases toward an "extra
    // job": a short active-op deadline reschedules a stuck SCHEDULED job sooner — see
    // CadencePolicy. After failureStreakThreshold consecutive failures the per-table retry backoff
    // backs
    // off exponentially so a chronically-failing table stops burning jobs.
    this.cadencePolicy =
        new CadencePolicy(
            Duration.ofHours(successRetryHours),
            Duration.ofHours(failureRetryHours),
            Duration.ofHours(staleTimeoutHours),
            failureStreakThreshold,
            Duration.ofHours(failureBackoffMaxHours));
    this.databaseDefaults =
        Optional.of(namespaceUri)
            .filter(uri -> !uri.isEmpty() && !uri.equalsIgnoreCase("false"))
            .map(uri -> databaseStatsCache(uri, token, trustStore));
  }

  private static LoadingCache<String, Map<String, String>> databaseStatsCache(
      String uri, String token, String trustStore) {
    OpenHouseCatalog catalog = new OpenHouseCatalog();
    catalog.initialize(
        "openhouse",
        Map.of(CatalogProperties.URI, uri, "auth-token", token, "trust-store", trustStore));
    return Caffeine.newBuilder()
        .maximumSize(4096)
        .expireAfterWrite(Duration.ofMinutes(1))
        .build(database -> loadDatabaseStatsSetting(catalog, database));
  }

  private static Map<String, String> loadDatabaseStatsSetting(
      OpenHouseCatalog catalog, String database) {
    try {
      return Optional.ofNullable(
              catalog.loadNamespaceMetadata(Namespace.of(database)).get(STATS_ENABLED_PROPERTY))
          .map(value -> Map.of(STATS_ENABLED_PROPERTY, value))
          .orElseGet(Map::of);
    } catch (NoSuchNamespaceException missing) {
      return Map.of();
    } catch (RESTException | ValidationException failure) {
      log.warn(
          "Skipping inherited stats collection for database {}: namespace lookup failed",
          database,
          failure);
      return Map.of();
    }
  }

  @Override
  public OperationTypeDto getOperationType() {
    return OperationTypeDto.TABLE_STATS_COLLECTION;
  }

  /**
   * Stats collection only reads the table, so it is safe on a replica (which the primary maintains
   * in another cluster). Opt in so replicas still get stats while maintenance operations stay off.
   */
  @Override
  public boolean runsOnReplica() {
    return true;
  }

  @Override
  public boolean isEnabled(TableDto table) {
    Map<String, String> tableProperties = table.getTableProperties();
    Map<String, String> databaseProperties =
        tableProperties.containsKey(STATS_ENABLED_PROPERTY)
            ? Map.of()
            : databaseDefaults.map(cache -> cache.get(table.getDatabaseName())).orElseGet(Map::of);
    return getEffectiveTableProperty(tableProperties, databaseProperties, STATS_ENABLED_PROPERTY)
        .map(Boolean::parseBoolean)
        .orElse(false);
  }

  @Override
  public boolean isActiveOpTimedOut(TableOperationDto op) {
    return cadencePolicy.isSubmissionTimedOut(op);
  }

  @Override
  public Instant nextEligibleAt(Instant from, boolean succeeded, int attempts) {
    return cadencePolicy.nextEligibleAt(from, succeeded, attempts);
  }

  @Override
  public boolean shouldSchedule(
      TableDto table,
      Optional<TableOperationDto> currentOp,
      Optional<TableOperationsHistoryDto> latestHistory,
      int consecutiveFailures) {
    if (cadencePolicy.isRetryBackoffEngaged(consecutiveFailures)) {
      // Operator-visible signal for a chronically-failing table (per-table retry backoff tripped).
      // TODO:
      // emit a metric here once a MeterRegistry is on the optimizer classpath; the backoff then
      // backs off exponentially rather than rescheduling every cadence.
      log.warn(
          "Stats-collection retry backoff engaged for {}.{} (uuid={}): {} consecutive failures; backing off",
          table.getDatabaseName(),
          table.getTableId(),
          table.getTableUuid(),
          consecutiveFailures);
    }
    return cadencePolicy.shouldSchedule(currentOp, latestHistory, consecutiveFailures);
  }
}
