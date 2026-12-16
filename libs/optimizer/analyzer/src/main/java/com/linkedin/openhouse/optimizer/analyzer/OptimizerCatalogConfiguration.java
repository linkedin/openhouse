package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.javaclient.OpenHouseCatalog;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class OptimizerCatalogConfiguration {
  @Bean
  @ConditionalOnProperty(name = "optimizer.catalog.uri")
  OpenHouseCatalog openHouseCatalog(
      @Value("${optimizer.catalog.uri}") String uri,
      @Value("${optimizer.catalog.auth-token:}") String token,
      @Value("${optimizer.catalog.trust-store:}") String trustStore) {
    OpenHouseCatalog catalog = new OpenHouseCatalog();
    catalog.initialize(
        "openhouse",
        Map.of(CatalogProperties.URI, uri, "auth-token", token, "trust-store", trustStore));
    return catalog;
  }
}
