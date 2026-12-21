package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.model.TableMetricDto;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.lang.Nullable;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

/**
 * Fans out post-commit metric publications asynchronously to every registered external {@link
 * TableMetricsSink} bean (e.g. Kafka) on a dedicated Reactor bounded-elastic scheduler with a
 * per-sink timeout. Callers return immediately without blocking on slow sinks; exceptions,
 * timeouts, and queue-full rejections are isolated per sink, logged at {@code ERROR}, and metered
 * via Micrometer counters.
 */
@Slf4j
public class CompositeTableMetricsPublisher implements TableMetricsPublisher, DisposableBean {

  static final String METRIC_SINK_ERRORS = "optimizer.metrics.sink.errors";
  static final String METRIC_SINK_DROPPED = "optimizer.metrics.sink.dropped";
  static final String REASON_ERROR = "error";
  static final String REASON_TIMEOUT = "timeout";
  static final String REASON_REJECTED = "rejected";

  // Async fan-out defaults: runs up to 4 sink publishes in parallel and buffers up to
  // 4 * 256 = 1,024 pending batches to absorb brief sink stalls during callback bursts without
  // blocking worker callbacks. Once full, excess batches are dropped and metered (reason=rejected).
  static final Duration DEFAULT_SINK_TIMEOUT = Duration.ofSeconds(5);
  static final int DEFAULT_MAX_THREADS = 4;
  static final int DEFAULT_QUEUE_CAPACITY_PER_THREAD = 256;
  private static final int IDLE_TTL_SECONDS = 60;

  private final List<TableMetricsSink> sinks;
  @Nullable private final MeterRegistry meterRegistry;
  private final Duration sinkTimeout;
  @Nullable private final Scheduler scheduler;
  private final boolean ownsScheduler;

  public CompositeTableMetricsPublisher(List<TableMetricsSink> sinks) {
    this(sinks, null);
  }

  public CompositeTableMetricsPublisher(
      List<TableMetricsSink> sinks, @Nullable MeterRegistry meterRegistry) {
    this(
        sinks,
        meterRegistry,
        DEFAULT_SINK_TIMEOUT,
        DEFAULT_MAX_THREADS,
        DEFAULT_QUEUE_CAPACITY_PER_THREAD);
  }

  public CompositeTableMetricsPublisher(
      List<TableMetricsSink> sinks,
      @Nullable MeterRegistry meterRegistry,
      Duration sinkTimeout,
      int maxThreads,
      int queueCapacityPerThread) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
    this.meterRegistry = meterRegistry;
    this.sinkTimeout =
        (sinkTimeout == null || sinkTimeout.isNegative() || sinkTimeout.isZero())
            ? DEFAULT_SINK_TIMEOUT
            : sinkTimeout;
    if (this.sinks.isEmpty()) {
      this.scheduler = null;
      this.ownsScheduler = false;
    } else {
      this.scheduler =
          Schedulers.newBoundedElastic(
              Math.max(1, maxThreads),
              Math.max(1, queueCapacityPerThread),
              "table-metrics-sink",
              IDLE_TTL_SECONDS,
              true);
      this.ownsScheduler = true;
    }
  }

  CompositeTableMetricsPublisher(
      List<TableMetricsSink> sinks,
      @Nullable MeterRegistry meterRegistry,
      Duration sinkTimeout,
      Scheduler scheduler) {
    this.sinks = sinks == null ? Collections.emptyList() : List.copyOf(sinks);
    this.meterRegistry = meterRegistry;
    this.sinkTimeout = Objects.requireNonNull(sinkTimeout, "sinkTimeout must not be null");
    this.scheduler = Objects.requireNonNull(scheduler, "scheduler must not be null");
    this.ownsScheduler = false;
  }

  @Override
  public void publish(List<TableMetricDto> metrics) {
    Objects.requireNonNull(metrics, "metrics must not be null");
    if (metrics.isEmpty()) {
      throw new IllegalArgumentException("metrics must not be empty");
    }
    if (sinks.isEmpty()) {
      return;
    }
    List<TableMetricDto> immutable = List.copyOf(metrics);
    sinks.stream().forEach(sink -> dispatchToSink(sink, immutable));
  }

  private void dispatchToSink(TableMetricsSink sink, List<TableMetricDto> batch) {
    String sinkName = sink.getClass().getSimpleName();
    Mono.fromRunnable(() -> sink.publish(batch))
        .subscribeOn(scheduler)
        .timeout(sinkTimeout)
        .doOnError(e -> recordFailure(sinkName, batch.size(), e))
        .onErrorComplete()
        .subscribe();
  }

  private void recordFailure(String sinkName, int batchSize, Throwable error) {
    String reason = classifyReason(error);
    if (meterRegistry != null) {
      meterRegistry.counter(METRIC_SINK_ERRORS, "sink", sinkName, "reason", reason).increment();
      meterRegistry
          .counter(METRIC_SINK_DROPPED, "sink", sinkName, "reason", reason)
          .increment(batchSize);
    }
    log.error(
        "TableMetricsSink {} failed ({}) to publish {} metric(s); continuing",
        sinkName,
        reason,
        batchSize,
        error);
  }

  private static String classifyReason(Throwable error) {
    if (error instanceof TimeoutException) {
      return REASON_TIMEOUT;
    }
    if (error instanceof RejectedExecutionException || Exceptions.isOverflow(error)) {
      return REASON_REJECTED;
    }
    return REASON_ERROR;
  }

  @Override
  public void destroy() {
    if (ownsScheduler && scheduler != null) {
      scheduler.dispose();
    }
  }
}
