package com.linkedin.openhouse.jobs.spark.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.common.metrics.OtelEmitter;
import com.linkedin.openhouse.jobs.util.AppConstants;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import java.util.Properties;
import org.apache.spark.ExceptionFailure;
import org.apache.spark.SparkConf;
import org.apache.spark.Success$;
import org.apache.spark.TaskEndReason;
import org.apache.spark.TaskKilled;
import org.apache.spark.executor.InputMetrics;
import org.apache.spark.executor.OutputMetrics;
import org.apache.spark.executor.ShuffleReadMetrics;
import org.apache.spark.executor.ShuffleWriteMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.scheduler.SparkListenerJobStart;
import org.apache.spark.scheduler.SparkListenerStageSubmitted;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.scheduler.StageInfo;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import scala.collection.JavaConverters;
import scala.collection.Seq;

class PerTableTaskMetricsListenerTest {

  @Test
  void computeMbPerCoreParsesMemoryAndOverhead() {
    SparkConf conf =
        new SparkConf()
            .set("spark.executor.memory", "10g")
            .set("spark.executor.memoryOverhead", "2g")
            .set("spark.executor.cores", "4");
    assertEquals(3072.0, PerTableTaskMetricsListener.computeMbPerCore(conf), 0.01);

    // Default overhead = max(384MB, 10% of 1024MB) = 384MB -> 1408 MB / 1 core
    SparkConf defaultConf = new SparkConf();
    assertEquals(1408.0, PerTableTaskMetricsListener.computeMbPerCore(defaultConf), 0.01);
  }

  @Test
  void isolatesMetricsAcrossConcurrentJobGroupsAndHandlesSpeculationAndFailures() {
    // 2048 MB per core -> 1000 ms execRunTime = 2048 MB-sec
    PerTableTaskMetricsListener listener = new PerTableTaskMetricsListener(2048.0);
    listener.startGroup("op-a");
    listener.startGroup("op-b");

    // op-a registered via onJobStart (stage 10)
    listener.onJobStart(jobStart(1, java.util.Collections.singletonList(10), "op-a"));
    // op-b registered via onStageSubmitted (stage 20, e.g. AQE lazy stage)
    listener.onStageSubmitted(stageSubmitted(20, "op-b"));

    // op-a: 1 succeeded task + 1 speculative TaskKilled (compute counted, I/O ignored, not a
    // failure)
    listener.onTaskEnd(
        taskEnd(10, Success$.MODULE$, taskMetrics(1000L, 500_000_000L, 100L, 4096L, 8192L, 512L)));
    TaskKilled killed = mock(TaskKilled.class);
    listener.onTaskEnd(
        taskEnd(10, killed, taskMetrics(500L, 200_000_000L, 50L, 4096L, 8192L, 512L)));

    // op-b: 1 real ExceptionFailure (compute counted AND tasksFailed incremented, I/O ignored)
    ExceptionFailure failure = mock(ExceptionFailure.class);
    listener.onTaskEnd(taskEnd(20, failure, taskMetrics(2000L, 1_000_000_000L, 0L, 1024L, 0L, 0L)));

    // Unattributed task (unknown stage)
    listener.onTaskEnd(taskEnd(999, Success$.MODULE$, taskMetrics(100L, 0L, 0L, 0L, 0L, 0L)));

    PerTableTaskMetricsListener.TableTaskMetrics a = listener.finishGroup("op-a", 1800L);
    PerTableTaskMetricsListener.TableTaskMetrics b = listener.finishGroup("op-b", 2500L);

    assertEquals(1L, listener.getUnattributedTasks());

    assertEquals(2L, a.getTasksTotal());
    assertEquals(0L, a.getTasksFailed()); // TaskKilled is speculation, not failure
    assertEquals(1500L, a.getExecutorRunTimeMs()); // includes speculative task compute
    assertEquals(700L, a.getExecutorCpuTimeMs());
    assertEquals(150L, a.getJvmGcTimeMs());
    assertEquals(4096L, a.getBytesRead()); // only from Success task
    assertEquals(8192L, a.getBytesWritten());
    assertEquals(512L, a.getShuffleWriteBytes());
    assertEquals(3072L, a.getEstMbSec()); // 1.5s * 2048 MB/core

    assertEquals(1L, b.getTasksTotal());
    assertEquals(1L, b.getTasksFailed());
    assertEquals(2000L, b.getExecutorRunTimeMs());
    assertEquals(0L, b.getBytesRead()); // ignored on failed task
    assertEquals(4096L, b.getEstMbSec()); // 2.0s * 2048 MB/core
  }

  @Test
  void emitPublishesOnlyLowCardinalityAttributes() {
    OtelEmitter emitter = mock(OtelEmitter.class);
    PerTableTaskMetricsListener.TableTaskMetrics metrics =
        new PerTableTaskMetricsListener.TableTaskMetrics(
            1200L, 4L, 0L, 3000L, 1500L, 20L, 1024L, 2048L, 0L, 512L, 65536L, 6144L, 0.001667);

    PerTableTaskMetricsListener.emit(
        emitter,
        "test-scope",
        "ORPHAN_FILES_DELETION",
        AppConstants.SUCCESS,
        "db.high_cardinality_table",
        "op-123",
        "uuid-456",
        metrics);

    ArgumentCaptor<Attributes> attrsCaptor = ArgumentCaptor.forClass(Attributes.class);
    verify(emitter)
        .time(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_WALL_TIME_MS),
            eq(1200L),
            attrsCaptor.capture());
    verify(emitter)
        .count(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_EST_MB_SEC),
            eq(6144L),
            attrsCaptor.capture());
    verify(emitter)
        .count(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_EXEC_RUN_TIME_MS),
            eq(3000L),
            attrsCaptor.capture());
    verify(emitter)
        .count(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_BYTES_READ),
            eq(1024L),
            attrsCaptor.capture());
    verify(emitter)
        .count(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_BYTES_WRITTEN),
            eq(2048L),
            attrsCaptor.capture());
    verify(emitter)
        .count(
            eq("test-scope"),
            eq(PerTableTaskMetricsListener.METRIC_SHUFFLE_WRITE_BYTES),
            eq(512L),
            attrsCaptor.capture());

    for (Attributes attrs : attrsCaptor.getAllValues()) {
      assertEquals("ORPHAN_FILES_DELETION", attrs.get(AttributeKey.stringKey("operation_type")));
      assertEquals(AppConstants.SUCCESS, attrs.get(AttributeKey.stringKey(AppConstants.STATUS)));
      assertNull(attrs.get(AttributeKey.stringKey(AppConstants.TABLE_NAME)));
      assertNull(attrs.get(AttributeKey.stringKey("table_uuid")));
      assertEquals(2, attrs.size());
    }
  }

  private static SparkListenerJobStart jobStart(
      int jobId, java.util.List<Object> stageIds, String groupId) {
    SparkListenerJobStart ev = mock(SparkListenerJobStart.class);
    @SuppressWarnings("unchecked")
    Seq<Object> seq = (Seq<Object>) (Seq<?>) JavaConverters.asScalaBuffer(stageIds).toSeq();
    when(ev.stageIds()).thenReturn(seq);
    Properties props = new Properties();
    props.setProperty(PerTableTaskMetricsListener.JOB_GROUP_ID_PROP, groupId);
    when(ev.properties()).thenReturn(props);
    return ev;
  }

  private static SparkListenerStageSubmitted stageSubmitted(int stageId, String groupId) {
    SparkListenerStageSubmitted ev = mock(SparkListenerStageSubmitted.class);
    StageInfo info = mock(StageInfo.class);
    when(info.stageId()).thenReturn(stageId);
    when(ev.stageInfo()).thenReturn(info);
    Properties props = new Properties();
    props.setProperty(PerTableTaskMetricsListener.JOB_GROUP_ID_PROP, groupId);
    when(ev.properties()).thenReturn(props);
    return ev;
  }

  private static SparkListenerTaskEnd taskEnd(int stageId, TaskEndReason reason, TaskMetrics tm) {
    SparkListenerTaskEnd ev = mock(SparkListenerTaskEnd.class);
    when(ev.stageId()).thenReturn(stageId);
    when(ev.reason()).thenReturn(reason);
    when(ev.taskMetrics()).thenReturn(tm);
    return ev;
  }

  private static TaskMetrics taskMetrics(
      long execRunMs,
      long cpuNs,
      long gcMs,
      long bytesRead,
      long bytesWritten,
      long shuffleWriteBytes) {
    TaskMetrics tm = mock(TaskMetrics.class);
    InputMetrics in = mock(InputMetrics.class);
    OutputMetrics out = mock(OutputMetrics.class);
    ShuffleReadMetrics sr = mock(ShuffleReadMetrics.class);
    ShuffleWriteMetrics sw = mock(ShuffleWriteMetrics.class);
    when(tm.executorRunTime()).thenReturn(execRunMs);
    when(tm.executorCpuTime()).thenReturn(cpuNs);
    when(tm.jvmGCTime()).thenReturn(gcMs);
    when(tm.peakExecutionMemory()).thenReturn(0L);
    when(in.bytesRead()).thenReturn(bytesRead);
    when(out.bytesWritten()).thenReturn(bytesWritten);
    when(sr.totalBytesRead()).thenReturn(0L);
    when(sw.bytesWritten()).thenReturn(shuffleWriteBytes);
    when(tm.inputMetrics()).thenReturn(in);
    when(tm.outputMetrics()).thenReturn(out);
    when(tm.shuffleReadMetrics()).thenReturn(sr);
    when(tm.shuffleWriteMetrics()).thenReturn(sw);
    return tm;
  }
}
