package com.linkedin.openhouse.optimizer.analyzer;

import static com.linkedin.openhouse.optimizer.analyzer.CadenceBasedStatsCollectionAnalyzer.STATS_ENABLED_PROPERTY;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.linkedin.openhouse.javaclient.OpenHouseCatalog;
import java.time.Duration;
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

@Slf4j
@Component
@ConditionalOnProperty(name = "optimizer.namespace.uri")
class DatabaseStatsDefaults {
  private final LoadingCache<String, Optional<String>> defaults;

  DatabaseStatsDefaults(
      @Value("${optimizer.namespace.uri}") String uri,
      @Value("${optimizer.namespace.auth-token:}") String token,
      @Value("${optimizer.namespace.trust-store:}") String trustStore) {
    OpenHouseCatalog catalog = new OpenHouseCatalog();
    catalog.initialize(
        "openhouse",
        Map.of(CatalogProperties.URI, uri, "auth-token", token, "trust-store", trustStore));
    defaults =
        Caffeine.newBuilder()
            .maximumSize(4096)
            .expireAfterWrite(Duration.ofMinutes(1))
            .build(database -> load(catalog, database));
  }

  Optional<String> statsSetting(String database) {
    return defaults.get(database);
  }

  private static Optional<String> load(OpenHouseCatalog catalog, String database) {
    try {
      return Optional.ofNullable(
          catalog.loadNamespaceMetadata(Namespace.of(database)).get(STATS_ENABLED_PROPERTY));
    } catch (NoSuchNamespaceException missing) {
      return Optional.empty();
    } catch (RESTException | ValidationException failure) {
      log.warn(
          "Skipping inherited stats collection for database {}: namespace lookup failed",
          database,
          failure);
      return Optional.empty();
    }
  }
}
