package com.linkedin.openhouse.optimizer.config;

import com.linkedin.openhouse.optimizer.metrics.TableMetricSpec;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsExporter;
import com.linkedin.openhouse.optimizer.metrics.TableMetricsProperties;
import com.linkedin.openhouse.optimizer.repository.TableMetricsRepository;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Schedules the 5-minute Micrometer/MDM metrics exporter inside {@code services/optimizer}. Hosted
 * in the service module (rather than {@code optimizer-common}) so standalone batch apps ({@code
 * analyzerapp}, {@code schedulerapp}) do not run duplicate exporters.
 *
 * <p>When multiple {@code services/optimizer} replicas share one database, every replica reports
 * the same fleet-wide gauge counts. Dashboards and SLO queries must aggregate across replicas using
 * {@code MAX} (never {@code SUM}), or set {@code optimizer.metrics.exporter.enabled=true} on a
 * single dedicated exporter replica.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(
    prefix = "optimizer.metrics.exporter",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true)
public class TableMetricsExporterConfiguration {

  @Bean
  public TableMetricsExporter tableMetricsExporter(
      TableMetricsRepository metricsRepository,
      TableMetricsProperties properties,
      ObjectProvider<TableMetricSpec> specs,
      MeterRegistry meterRegistry,
      @Value("${cluster.name:unknown}") String clusterName) {
    return new TableMetricsExporter(
        metricsRepository,
        properties,
        specs.orderedStream().collect(Collectors.toList()),
        meterRegistry,
        clusterName);
  }

  @Bean
  public ScheduledTableMetricsExportTask scheduledTableMetricsExportTask(
      TableMetricsExporter exporter) {
    return new ScheduledTableMetricsExportTask(exporter);
  }

  @RequiredArgsConstructor
  static class ScheduledTableMetricsExportTask {
    private final TableMetricsExporter exporter;

    @Scheduled(fixedDelayString = "${optimizer.metrics.exporter.interval-ms:300000}")
    void run() {
      exporter.exportOnce();
    }
  }
}
