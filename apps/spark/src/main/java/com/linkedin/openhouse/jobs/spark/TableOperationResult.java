package com.linkedin.openhouse.jobs.spark;

import com.linkedin.openhouse.jobs.spark.optimizer.ObservationRecord;
import com.linkedin.openhouse.optimizer.client.model.OperationObservation;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Outcome of processing a single table in a batched optimizer job: either a success, or a failure
 * carrying the failure reason ({@code ExceptionClass: message}). Modeling it as a success/failure
 * value keeps a failure reason from existing on a successful result — there is no nullable "reason"
 * field to misread — and gives both batched apps one place to derive and bound the reason.
 *
 * <p>The exception class gives a groupable failure type; the message adds detail. The reason is
 * truncated to {@link #MAX_FAILURE_REASON_LENGTH} to fit the optimizer {@code failure_reason}
 * column; the full stack trace still belongs in the executor logs.
 */
public final class TableOperationResult {

  static final int MAX_FAILURE_REASON_LENGTH = 1024;
  static final int MAX_FAILURE_STACK_TRACE_LENGTH = 4096;

  private final String failureReason;
  private final String failureStackTrace;
  private final List<OperationObservation> observations;

  private TableOperationResult(
      String failureReason,
      String failureStackTrace,
      List<OperationObservation> apiObservations,
      boolean alreadyConverted) {
    this.failureReason = failureReason;
    this.failureStackTrace = failureStackTrace;
    this.observations =
        apiObservations == null || apiObservations.isEmpty()
            ? Collections.emptyList()
            : Collections.unmodifiableList(apiObservations);
  }

  private TableOperationResult(
      String failureReason,
      String failureStackTrace,
      List<? extends ObservationRecord> observations) {
    this(
        failureReason,
        failureStackTrace,
        observations == null || observations.isEmpty()
            ? Collections.emptyList()
            : observations.stream().map(ObservationRecord::toApiModel).collect(Collectors.toList()),
        true);
  }

  private TableOperationResult(
      String failureReason, List<? extends ObservationRecord> observations) {
    this(failureReason, null, observations);
  }

  public static TableOperationResult success() {
    return new TableOperationResult(null, Collections.emptyList());
  }

  public static TableOperationResult success(ObservationRecord... observations) {
    return new TableOperationResult(
        null, observations == null ? Collections.emptyList() : Arrays.asList(observations));
  }

  public static TableOperationResult success(List<? extends ObservationRecord> observations) {
    return new TableOperationResult(null, observations);
  }
  /**
   * A failure whose reason is {@code ExceptionClass: message} (e.g. {@code
   * java.lang.OutOfMemoryError: Java heap space}), bounded to {@link #MAX_FAILURE_REASON_LENGTH}.
   */
  public static TableOperationResult failure(Throwable t) {
    String message = t.getMessage();
    String reason = t.getClass().getName() + (message == null ? "" : ": " + message);
    if (reason.length() > MAX_FAILURE_REASON_LENGTH) {
      reason = reason.substring(0, MAX_FAILURE_REASON_LENGTH);
    }
    return new TableOperationResult(reason, formatStackTrace(t), Collections.emptyList());
  }

  private static String formatStackTrace(Throwable t) {
    StringWriter sw = new StringWriter();
    t.printStackTrace(new PrintWriter(sw));
    String trace = sw.toString();
    if (trace.length() > MAX_FAILURE_STACK_TRACE_LENGTH) {
      return trace.substring(0, MAX_FAILURE_STACK_TRACE_LENGTH);
    }
    return trace;
  }

  public boolean isSuccess() {
    return failureReason == null;
  }

  /** The failure reason ({@code ExceptionClass: message}), or empty for a success. */
  public Optional<String> failureReason() {
    return Optional.ofNullable(failureReason);
  }

  /**
   * Truncated stack trace for a failure (up to {@link #MAX_FAILURE_STACK_TRACE_LENGTH}), or empty.
   */
  public Optional<String> failureStackTrace() {
    return Optional.ofNullable(failureStackTrace);
  }

  /** Optional generic {@code (metric, value, unit)} observations collected by the worker. */
  public List<OperationObservation> observations() {
    return observations;
  }

  /**
   * Returns a copy of this result with {@code additional} observations appended (for example,
   * per-table {@code run.*} compute/I/O telemetry attached to both success and failure callbacks).
   */
  public TableOperationResult withAdditionalObservations(
      List<? extends ObservationRecord> additional) {
    if (additional == null || additional.isEmpty()) {
      return this;
    }
    List<OperationObservation> merged =
        new ArrayList<>(this.observations.size() + additional.size());
    merged.addAll(this.observations);
    for (ObservationRecord record : additional) {
      merged.add(record.toApiModel());
    }
    return new TableOperationResult(this.failureReason, this.failureStackTrace, merged, true);
  }
}
