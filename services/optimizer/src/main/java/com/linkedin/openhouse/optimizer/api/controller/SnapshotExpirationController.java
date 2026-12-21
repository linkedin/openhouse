package com.linkedin.openhouse.optimizer.api.controller;

import com.linkedin.openhouse.optimizer.api.spec.RecordSnapshotExpirationRequest;
import com.linkedin.openhouse.optimizer.api.spec.SnapshotExpiration;
import com.linkedin.openhouse.optimizer.service.OptimizerDataService;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** REST controller for tables' snapshot expiration assessments. */
@RestController
@RequestMapping("/v1/optimizer/snapshot-expiration")
@RequiredArgsConstructor
public class SnapshotExpirationController {

  private final OptimizerDataService service;

  /**
   * Record an assessment made outside a commit, such as the snapshot expiration job's assessment
   * after it ran. Returns the assessment kept, which is the stored one when it read newer metadata.
   */
  @ApiResponses(value = {@ApiResponse(responseCode = "200", description = "Assessment PUT: OK")})
  @PutMapping("/{tableUuid}")
  public ResponseEntity<SnapshotExpiration> recordSnapshotExpiration(
      @PathVariable String tableUuid, @RequestBody RecordSnapshotExpirationRequest request) {
    if (request.getSnapshotExpiration() == null) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "snapshotExpiration is required");
    }
    return ResponseEntity.ok(
        SnapshotExpiration.fromModel(
            service.recordSnapshotExpiration(
                request
                    .getSnapshotExpiration()
                    .toModel(tableUuid, request.getDatabaseName(), request.getTableName()))));
  }

  /** The table's newest assessment. Returns 404 if none was received. */
  @ApiResponses(
      value = {
        @ApiResponse(responseCode = "200", description = "Assessment GET: OK"),
        @ApiResponse(responseCode = "404", description = "Assessment GET: NOT_FOUND")
      })
  @GetMapping("/{tableUuid}")
  public ResponseEntity<SnapshotExpiration> getSnapshotExpiration(@PathVariable String tableUuid) {
    return service
        .getSnapshotExpiration(tableUuid)
        .map(SnapshotExpiration::fromModel)
        .map(ResponseEntity::ok)
        .orElseThrow(
            () ->
                new ResponseStatusException(
                    HttpStatus.NOT_FOUND, "No snapshot expiration assessment for " + tableUuid));
  }
}
