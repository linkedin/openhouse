package com.linkedin.openhouse.optimizer.observation;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for optimizer table-maintenance observations ({@code
 * optimizer.observations.*}).
 */
@Data
@ConfigurationProperties(prefix = "optimizer.observations")
public class ObservationProperties {

  /**
   * Logical cluster identifier stamped onto every enriched {@code TableObservationDto} (e.g. {@code
   * holdem}, {@code war}) so downstream sinks (Kafka/InLogs, MDM) never need to look it up.
   */
  private String clusterId = "unknown";

  /** Settings for the built-in optimizer database {@link ObservationSink}. */
  private Db db = new Db();

  @Data
  public static class Db {
    /** Whether to upsert latest observations into {@code table_observations}. */
    private boolean enabled = true;
  }
}
