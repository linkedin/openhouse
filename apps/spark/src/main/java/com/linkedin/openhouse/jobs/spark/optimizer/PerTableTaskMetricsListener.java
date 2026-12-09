package com.linkedin.openhouse.jobs.spark.optimizer;

import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.util.AppConstants;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.SparkConf;
import org.apache.spark.Success$;
import org.apache.spark.TaskEndReason;
import org.apache.spark.TaskKilled;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.network.util.JavaUtils;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageSubmitted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import scala.collection.JavaConverters;

/**
 * Attributes Spark {@link TaskMetrics} to individual table operations inside a batched Spark job,
 * keyed by {@code spark.jobGroup.id} (set per worker thread to the operation ID).
 *
 * <p>Design notes verified on live KJP Spark clusters:
 *
 * <ul>
 *   <li>Maps {@code stageId -> jobGroupId} on both {@link #onJobStart} and {@link
 *       #onStageSubmitted} so lazily-submitted and AQE stages are always attributed.
 *   <li>Accumulates compute time ({@code executorRunTime}, {@code executorCpuTime}, {@code
 *       estMbSec}) across <b>all</b> finished tasks including speculative {@link TaskKilled} and
 *       retried failures, because those burn real cluster resources.
 *   <li>Accumulates logical I/O ({@code bytesRead}, {@code bytesWritten}, {@code shuffleReadBytes},
 *       {@code shuffleWriteBytes}) only on {@link Success$} tasks so speculative/failed retries do
 *       not double-count table I/O, and excludes {@link TaskKilled} from {@code tasksFailed}.
 *   <li>Emits low-cardinality fleet counters to OTEL/MDM keyed only by {@code (scope, status)} —
 *       never {@code table_name} or {@code table_uuid} — while logging exact per-table numbers for
 *       per-table debugging and TCO pipelines.
 * </ul>
 */
@Slf4j
public class PerTableTaskMetricsListener extends SparkListener {

  static final String JOB_GROUP_ID_PROP = "spark.jobGroup.id";
  static final String ATTR_SCOPE = "scope";

  public static final String METRIC_EXEC_RUN_TIME_MS = "optimizer_table_exec_run_time_ms";
  public static final String METRIC_EST_MB_SEC = "optimizer_table_est_mb_sec";
  public static final String METRIC_WALL_TIME_MS = "optimizer_table_wall_time_ms";
  public static final String METRIC_BYTES_READ = "optimizer_table_bytes_read";
  public static final String METRIC_BYTES_WRITTEN = "optimizer_table_bytes_written";
  public static final String METRIC_SHUFFLE_WRITE_BYTES = "optimizer_table_shuffle_write_bytes";

  private static final long MIN_OVERHEAD_MB = 384L;
  private static final double DEFAULT_OVERHEAD_FRACTION = 0.10;
  private static final double MB_SEC_PER_GB_HR = 1024.0 * 3600.0;

  private final double mbPerCore;
  private final ConcurrentHashMap<Integer, String> stageToGroup = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<String, MutableBucket> buckets = new ConcurrentHashMap<>();
  private final LongAdder unattributedTasks = new LongAdder();

  public PerTableTaskMetricsListener(SparkConf conf) {
    this(computeMbPerCore(conf));
  }

  PerTableTaskMetricsListener(double mbPerCore) {
    this.mbPerCore = mbPerCore;
  }

  /**
   * Computes allocated executor memory (heap + overhead) in MB per executor core from {@link
   * SparkConf}, using public {@link JavaUtils#byteStringAsMb(String)}.
   */
  public static double computeMbPerCore(SparkConf conf) {
    String execMemStr = conf.get("spark.executor.memory", "1g");
    String execOverheadStr = conf.get("spark.executor.memoryOverhead", "");
    int execCores = Math.max(1, conf.getInt("spark.executor.cores", 1));
    long execMemMb = JavaUtils.byteStringAsMb(execMemStr);
    long execOverheadMb =
        execOverheadStr != null && !execOverheadStr.isEmpty() && !"0m".equals(execOverheadStr)
            ? JavaUtils.byteStringAsMb(execOverheadStr)
            : Math.max(MIN_OVERHEAD_MB, (long) (execMemMb * DEFAULT_OVERHEAD_FRACTION));
    return (double) (execMemMb + execOverheadMb) / execCores;
  }

  /** Registers a bucket before work starts so zero-task operations still get a snapshot. */
  public void startGroup(String groupId) {
    buckets.computeIfAbsent(groupId, k -> new MutableBucket());
  }

  @Override
  public void onJobStart(SparkListenerJobStart jobStart) {
    String groupId = extractJobGroupId(jobStart.properties());
    if (groupId != null && jobStart.stageIds() != null) {
      for (Object sid : JavaConverters.seqAsJavaListConverter(jobStart.stageIds()).asJava()) {
        stageToGroup.put((Integer) sid, groupId);
      }
    }
  }

  @Override
  public void onStageSubmitted(SparkListenerStageSubmitted stageSubmitted) {
    String groupId = extractJobGroupId(stageSubmitted.properties());
    if (groupId != null && stageSubmitted.stageInfo() != null) {
      stageToGroup.put(stageSubmitted.stageInfo().stageId(), groupId);
    }
  }

  @Override
  public void onTaskEnd(SparkListenerTaskEnd taskEnd) {
    String groupId = stageToGroup.get(taskEnd.stageId());
    if (groupId == null) {
      unattributedTasks.increment();
      return;
    }
    MutableBucket bucket = buckets.computeIfAbsent(groupId, k -> new MutableBucket());
    bucket.tasksTotal.increment();

    TaskEndReason reason = taskEnd.reason();
    boolean succeeded = Success$.MODULE$.equals(reason);
    if (!succeeded && !(reason instanceof TaskKilled)) {
      bucket.tasksFailed.increment();
    }

    TaskMetrics tm = taskEnd.taskMetrics();
    if (tm != null) {
      bucket.executorRunTimeMs.add(tm.executorRunTime());
      bucket.executorCpuTimeNs.add(tm.executorCpuTime());
      bucket.jvmGcTimeMs.add(tm.jvmGCTime());
      bucket.peakExecutionMemoryBytes.accumulateAndGet(tm.peakExecutionMemory(), Math::max);
      if (succeeded) {
        if (tm.inputMetrics() != null) {
          bucket.bytesRead.add(tm.inputMetrics().bytesRead());
        }
        if (tm.outputMetrics() != null) {
          bucket.bytesWritten.add(tm.outputMetrics().bytesWritten());
        }
        if (tm.shuffleReadMetrics() != null) {
          bucket.shuffleReadBytes.add(tm.shuffleReadMetrics().totalBytesRead());
        }
        if (tm.shuffleWriteMetrics() != null) {
          bucket.shuffleWriteBytes.add(tm.shuffleWriteMetrics().bytesWritten());
        }
      }
    }
  }

  /**
   * Snapshots and removes the metrics bucket for {@code groupId} once a table finishes. Returns a
   * zeroed snapshot if no tasks ran for {@code groupId}.
   */
  public TableTaskMetrics finishGroup(String groupId, long wallTimeMs) {
    MutableBucket b = buckets.remove(groupId);
    if (b == null) {
      return new TableTaskMetrics(wallTimeMs, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0.0);
    }
    long execRunMs = b.executorRunTimeMs.sum();
    long estMbSec = Math.round((execRunMs / 1000.0) * mbPerCore);
    double estGbHr = (execRunMs / 1000.0) * mbPerCore / MB_SEC_PER_GB_HR;
    return new TableTaskMetrics(
        wallTimeMs,
        b.tasksTotal.sum(),
        b.tasksFailed.sum(),
        execRunMs,
        b.executorCpuTimeNs.sum() / 1_000_000L,
        b.jvmGcTimeMs.sum(),
        b.bytesRead.sum(),
        b.bytesWritten.sum(),
        b.shuffleReadBytes.sum(),
        b.shuffleWriteBytes.sum(),
        b.peakExecutionMemoryBytes.get(),
        estMbSec,
        estGbHr);
  }

  /**
   * Emits low-cardinality fleet counters to OTEL/MDM (keyed only by {@code scope} and {@code
   * status}, never by table) and logs the full per-table breakdown for InLogs/TCO correlation.
   */
  public static void emit(
      OtelEmitter otelEmitter,
      String metricsScope,
      String operationScope,
      String status,
      String fqtn,
      @Nullable String operationId,
      @Nullable String tableUuid,
      TableTaskMetrics metrics) {
    Attributes fleetAttrs =
        Attributes.of(
            AttributeKey.stringKey(ATTR_SCOPE),
            operationScope,
            AttributeKey.stringKey(AppConstants.STATUS),
            status);
    otelEmitter.time(metricsScope, METRIC_WALL_TIME_MS, metrics.getWallTimeMs(), fleetAttrs);
    if (metrics.getExecutorRunTimeMs() > 0) {
      otelEmitter.count(
          metricsScope, METRIC_EXEC_RUN_TIME_MS, metrics.getExecutorRunTimeMs(), fleetAttrs);
    }
    if (metrics.getEstMbSec() > 0) {
      otelEmitter.count(metricsScope, METRIC_EST_MB_SEC, metrics.getEstMbSec(), fleetAttrs);
    }
    if (metrics.getBytesRead() > 0) {
      otelEmitter.count(metricsScope, METRIC_BYTES_READ, metrics.getBytesRead(), fleetAttrs);
    }
    if (metrics.getBytesWritten() > 0) {
      otelEmitter.count(metricsScope, METRIC_BYTES_WRITTEN, metrics.getBytesWritten(), fleetAttrs);
    }
    if (metrics.getShuffleWriteBytes() > 0) {
      otelEmitter.count(
          metricsScope, METRIC_SHUFFLE_WRITE_BYTES, metrics.getShuffleWriteBytes(), fleetAttrs);
    }
    log.info(
        "Table task metrics: scope={} status={} fqtn={} operationId={} tableUuid={} "
            + "wallMs={} tasks={} tasksFailed={} execRunMs={} cpuMs={} gcMs={} "
            + "bytesRead={} bytesWritten={} shuffleReadBytes={} shuffleWriteBytes={} "
            + "peakExecMemBytes={} estMbSec={} estGbHr={}",
        operationScope,
        status,
        fqtn,
        operationId != null ? operationId : "",
        tableUuid != null ? tableUuid : "",
        metrics.getWallTimeMs(),
        metrics.getTasksTotal(),
        metrics.getTasksFailed(),
        metrics.getExecutorRunTimeMs(),
        metrics.getExecutorCpuTimeMs(),
        metrics.getJvmGcTimeMs(),
        metrics.getBytesRead(),
        metrics.getBytesWritten(),
        metrics.getShuffleReadBytes(),
        metrics.getShuffleWriteBytes(),
        metrics.getPeakExecutionMemoryBytes(),
        metrics.getEstMbSec(),
        String.format("%.6f", metrics.getEstGbHr()));
  }

  public long getUnattributedTasks() {
    return unattributedTasks.sum();
  }

  public double getMbPerCore() {
    return mbPerCore;
  }

  @Nullable
  private static String extractJobGroupId(@Nullable Properties properties) {
    if (properties == null) {
      return null;
    }
    String val = properties.getProperty(JOB_GROUP_ID_PROP);
    return (val == null || val.isEmpty()) ? null : val;
  }

  private static final class MutableBucket {
    final LongAdder tasksTotal = new LongAdder();
    final LongAdder tasksFailed = new LongAdder();
    final LongAdder executorRunTimeMs = new LongAdder();
    final LongAdder executorCpuTimeNs = new LongAdder();
    final LongAdder jvmGcTimeMs = new LongAdder();
    final LongAdder bytesRead = new LongAdder();
    final LongAdder bytesWritten = new LongAdder();
    final LongAdder shuffleReadBytes = new LongAdder();
    final LongAdder shuffleWriteBytes = new LongAdder();
    final AtomicLong peakExecutionMemoryBytes = new AtomicLong(0L);
  }

  /** Immutable per-table Spark task metrics snapshot. */
  @Value
  public static class TableTaskMetrics {
    long wallTimeMs;
    long tasksTotal;
    long tasksFailed;
    long executorRunTimeMs;
    long executorCpuTimeMs;
    long jvmGcTimeMs;
    long bytesRead;
    long bytesWritten;
    long shuffleReadBytes;
    long shuffleWriteBytes;
    long peakExecutionMemoryBytes;
    long estMbSec;
    double estGbHr;

    /**
     * Converts this per-table run snapshot into append-only {@code run.*} {@link ObservationRecord}
     * entries for the optimizer callback (published to Kafka for per-table cost/TCO aggregation,
     * skipped by state-table upserts).
     */
    public List<ObservationRecord> toObservations() {
      List<ObservationRecord> obs = new ArrayList<>(12);
      obs.add(GenericObservation.of("run.wall_time_ms", (double) wallTimeMs, "ms"));
      obs.add(GenericObservation.of("run.tasks_total", (double) tasksTotal, "count"));
      obs.add(GenericObservation.of("run.tasks_failed", (double) tasksFailed, "count"));
      obs.add(GenericObservation.of("run.executor_run_time_ms", (double) executorRunTimeMs, "ms"));
      obs.add(GenericObservation.of("run.executor_cpu_time_ms", (double) executorCpuTimeMs, "ms"));
      obs.add(GenericObservation.of("run.jvm_gc_time_ms", (double) jvmGcTimeMs, "ms"));
      obs.add(GenericObservation.of("run.est_mb_sec", (double) estMbSec, "mb_sec"));
      if (bytesRead > 0) {
        obs.add(GenericObservation.of("run.bytes_read", (double) bytesRead, "bytes"));
      }
      if (bytesWritten > 0) {
        obs.add(GenericObservation.of("run.bytes_written", (double) bytesWritten, "bytes"));
      }
      if (shuffleReadBytes > 0) {
        obs.add(
            GenericObservation.of("run.shuffle_read_bytes", (double) shuffleReadBytes, "bytes"));
      }
      if (shuffleWriteBytes > 0) {
        obs.add(
            GenericObservation.of("run.shuffle_write_bytes", (double) shuffleWriteBytes, "bytes"));
      }
      if (peakExecutionMemoryBytes > 0) {
        obs.add(
            GenericObservation.of(
                "run.peak_exec_mem_bytes", (double) peakExecutionMemoryBytes, "bytes"));
      }
      return Collections.unmodifiableList(obs);
    }
  }
}
