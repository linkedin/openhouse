package com.linkedin.openhouse.optimizer.config;

import com.linkedin.openhouse.optimizer.observation.ObservationMetricSpec;
import com.linkedin.openhouse.optimizer.observation.ObservationMetricsExporter;
import com.linkedin.openhouse.optimizer.observation.ObservationProperties;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Schedules the 5-minute Micrometer/MDM observation exporter inside {@code services/optimizer}.
 * Hosted in the service module (rather than {@code optimizer-common}) so standalone batch apps
 * ({@code analyzerapp}, {@code schedulerapp}) do not run duplicate exporters.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(
    prefix = "optimizer.observations.exporter",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true)
public class ObservationExporterConfiguration {

  @Bean
  public ObservationMetricsExporter observationMetricsExporter(
      TableObservationsRepository observationsRepository,
      ObservationProperties properties,
      ObjectProvider<ObservationMetricSpec> specs,
      MeterRegistry meterRegistry) {
    return new ObservationMetricsExporter(
        observationsRepository,
        properties,
        specs.orderedStream().collect(Collectors.toList()),
        meterRegistry);
  }

  @Bean
  public ScheduledObservationExportTask scheduledObservationExportTask(
      ObservationMetricsExporter exporter) {
    return new ScheduledObservationExportTask(exporter);
  }

  @RequiredArgsConstructor
  static class ScheduledObservationExportTask {
    private final ObservationMetricsExporter exporter;

    @Scheduled(fixedDelayString = "${optimizer.observations.exporter.interval-ms:300000}")
    void run() {
      exporter.exportOnce();
    }
  }
}
