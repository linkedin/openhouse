package com.linkedin.openhouse.optimizer.metrics;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for optimizer table-maintenance metrics ({@code
 * optimizer.metrics.*}). Holds only deployment-tunable knobs; metric definitions live in code as
 * {@link TableMetricSpec} beans.
 */
@Data
@ConfigurationProperties(prefix = "optimizer.metrics")
public class TableMetricsProperties {

  /** Settings for the periodic Micrometer/MDM metrics exporter. */
  private Exporter exporter = new Exporter();

  /**
   * Optional per-{@code (source, metric)} numeric overrides for {@code threshold} and {@code
   * freshnessWindowMs}. Unspecified entries fall back to each {@link TableMetricSpec}'s code
   * defaults.
   */
  private Map<String, Map<String, ThresholdOverride>> thresholds = new HashMap<>();

  /** Resolve the effective threshold for {@code spec}, applying any configured override. */
  public Optional<Double> resolveThreshold(TableMetricSpec spec) {
    return overrideFor(spec)
        .map(ThresholdOverride::getThreshold)
        .or(() -> Optional.ofNullable(spec.getDefaultThreshold()));
  }

  /** Resolve the effective freshness window in ms for {@code spec}, applying any override. */
  public long resolveFreshnessWindowMs(TableMetricSpec spec) {
    return overrideFor(spec)
        .map(ThresholdOverride::getFreshnessWindowMs)
        .orElse(spec.getDefaultFreshnessWindowMs());
  }

  private Optional<ThresholdOverride> overrideFor(TableMetricSpec spec) {
    if (thresholds == null || spec == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(thresholds.get(spec.getSource()))
        .map(byMetric -> byMetric.get(spec.getMetric()));
  }

  @Data
  public static class Exporter {
    /** Whether the periodic Micrometer/MDM exporter runs in this process. */
    private boolean enabled = true;

    /** Export cadence in milliseconds (default 5 minutes). */
    private long intervalMs = Duration.ofMinutes(5).toMillis();
  }

  @Data
  public static class ThresholdOverride {
    /** Optional override for the spec's good/bad threshold. */
    private Double threshold;

    /** Optional override for the spec's freshness window in milliseconds. */
    private Long freshnessWindowMs;
  }
}
