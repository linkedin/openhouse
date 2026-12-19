package com.linkedin.openhouse.optimizer.api.controller;

import com.linkedin.openhouse.optimizer.api.spec.OperationStatus;
import com.linkedin.openhouse.optimizer.api.spec.OperationType;
import com.linkedin.openhouse.optimizer.api.spec.TableMetric;
import com.linkedin.openhouse.optimizer.api.spec.TableOperations;
import com.linkedin.openhouse.optimizer.api.spec.TableOperationsHistory;
import com.linkedin.openhouse.optimizer.api.spec.UpdateOperationRequest;
import com.linkedin.openhouse.optimizer.model.MetricDto;
import com.linkedin.openhouse.optimizer.service.OptimizerDataService;
import io.micrometer.core.instrument.MeterRegistry;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** REST controller for {@code table_operations}. */
@Slf4j
@RestController
@RequestMapping("/v1/optimizer/operations")
@RequiredArgsConstructor
public class TableOperationsController {

  static final String METRIC_VALIDATION_DROPPED = "optimizer.metrics.validation.dropped";
  private static final int MAX_METRIC_NAME_LENGTH = 64;
  private static final int MAX_UNIT_LENGTH = 16;

  private final OptimizerDataService service;
  private final ObjectProvider<MeterRegistry> meterRegistryProvider;

  /**
   * Report an update to an operation. {@code id} comes from the URL; the body's {@code operationId}
   * must match (the controller rejects mismatched requests with 400). The backend looks up the
   * operation row, writes a history entry with the operation's table metadata, and returns 201
   * Created with the history row, or 404 if the operation does not exist.
   */
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "201", description = "Operation UPDATE: CREATED"),
        @ApiResponse(responseCode = "400", description = "Operation UPDATE: BAD_REQUEST"),
        @ApiResponse(responseCode = "404", description = "Operation UPDATE: NOT_FOUND")
      })
  @PostMapping("/{id}/update")
  public ResponseEntity<TableOperationsHistory> updateOperation(
      @PathVariable String id, @RequestBody UpdateOperationRequest request) {
    if (!StringUtils.hasText(request.getOperationId())) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "operationId is required");
    }
    if (!Objects.equals(id, request.getOperationId())) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST,
          String.format(
              "operationId in body (%s) does not match path id (%s)",
              request.getOperationId(), id));
    }
    if (request.getStatus() == null) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "status is required");
    }
    List<MetricDto> metrics = sanitizeAndConvertMetrics(id, request.getMetrics());
    return service
        .updateOperation(
            id,
            request.getStatus().toModel(),
            request.getFailureReason(),
            request.getFailureStackTrace(),
            metrics)
        .map(
            history ->
                ResponseEntity.status(HttpStatus.CREATED)
                    .body(TableOperationsHistory.fromModel(history)))
        .orElseThrow(
            () ->
                new ResponseStatusException(
                    HttpStatus.NOT_FOUND, String.format("no operation with id %s", id)));
  }

  /**
   * Drop malformed or oversized metric entries rather than rejecting the callback with 400 so a bad
   * metric payload never blocks advancing the operation's state.
   */
  private List<MetricDto> sanitizeAndConvertMetrics(String operationId, List<TableMetric> metrics) {
    if (metrics == null) {
      return Collections.emptyList();
    }
    return metrics.stream()
        .filter(obs -> isValidMetric(operationId, obs))
        .map(TableMetric::toModel)
        .collect(Collectors.toList());
  }

  private boolean isValidMetric(String operationId, TableMetric obs) {
    if (obs == null) {
      recordDroppedMetric(operationId, "null_entry", null);
      return false;
    }
    String metric = obs.getMetric();
    String unit = obs.getUnit();
    if (!StringUtils.hasText(metric)) {
      recordDroppedMetric(operationId, "missing_metric", metric);
      return false;
    }
    if (!StringUtils.hasText(unit)) {
      recordDroppedMetric(operationId, "missing_unit", metric);
      return false;
    }
    if (metric.codePointCount(0, metric.length()) > MAX_METRIC_NAME_LENGTH) {
      recordDroppedMetric(operationId, "metric_too_long", metric);
      return false;
    }
    if (unit.codePointCount(0, unit.length()) > MAX_UNIT_LENGTH) {
      recordDroppedMetric(operationId, "unit_too_long", metric);
      return false;
    }
    return true;
  }

  private void recordDroppedMetric(String operationId, String reason, String metric) {
    MeterRegistry registry = meterRegistryProvider.getIfAvailable();
    if (registry != null) {
      registry.counter(METRIC_VALIDATION_DROPPED, "reason", reason).increment();
    }
    log.warn(
        "Dropping invalid metric entry (reason={}, metric={}) on operation {} callback",
        reason,
        metric,
        operationId);
  }

  /** Fetch a single operation row by its ID, regardless of status. Returns 404 if not found. */
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Operation GET: OK"),
        @ApiResponse(responseCode = "404", description = "Operation GET: NOT_FOUND")
      })
  @GetMapping("/{id}")
  public ResponseEntity<TableOperations> getTableOperation(@PathVariable String id) {
    return service
        .getTableOperation(id)
        .map(TableOperations::fromModel)
        .map(ResponseEntity::ok)
        .orElseThrow(
            () ->
                new ResponseStatusException(
                    HttpStatus.NOT_FOUND, String.format("no operation with id %s", id)));
  }

  /**
   * List operations matching the given filters, capped at {@code limit} rows. Every filter is
   * optional; {@code limit} is required so callers always state how much they want back.
   */
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Operation SEARCH: OK"),
        @ApiResponse(responseCode = "400", description = "Operation SEARCH: BAD_REQUEST")
      })
  @GetMapping
  public ResponseEntity<List<TableOperations>> listTableOperations(
      @RequestParam(required = false) OperationType operationType,
      @RequestParam(required = false) OperationStatus status,
      @RequestParam(required = false) String databaseName,
      @RequestParam(required = false) String tableName,
      @RequestParam(required = false) String tableUuid,
      @RequestParam int limit) {
    List<TableOperations> result =
        service
            .listTableOperations(
                Optional.ofNullable(operationType).map(OperationType::toModel),
                Optional.ofNullable(status).map(OperationStatus::toModel),
                Optional.ofNullable(databaseName),
                Optional.ofNullable(tableName),
                Optional.ofNullable(tableUuid),
                limit)
            .stream()
            .map(TableOperations::fromModel)
            .collect(Collectors.toList());
    return ResponseEntity.ok(result);
  }
}
