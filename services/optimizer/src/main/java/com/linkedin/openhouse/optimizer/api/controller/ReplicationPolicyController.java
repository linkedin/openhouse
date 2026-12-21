package com.linkedin.openhouse.optimizer.api.controller;

import com.linkedin.openhouse.optimizer.analyzer.ReplicationPolicyAnalyzer;
import com.linkedin.openhouse.optimizer.model.TableDto;
import com.linkedin.openhouse.optimizer.scheduler.ReplicationScheduler;
import java.util.Map;
import java.util.Optional;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/v1/optimizer/replication")
@RequiredArgsConstructor
public class ReplicationPolicyController {
  private final ReplicationPolicyAnalyzer analyzer;
  private final Optional<ReplicationScheduler> scheduler;

  @Value("${optimizer.replication.enabled:false}")
  private boolean enabled;

  @Data
  public static class ReplicationPolicyChange {
    private String databaseName;
    private String tableName;
    private Map<String, String> tableProperties;
    private Map<String, String> destinations;
  }

  @PutMapping("/{tableUuid}/revisions/{revision}")
  @ResponseStatus(HttpStatus.NO_CONTENT)
  public void applyReplicationPolicy(
      @PathVariable String tableUuid,
      @PathVariable long revision,
      @RequestBody ReplicationPolicyChange policy) {
    if (!enabled) {
      throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    }
    ReplicationScheduler runner =
        scheduler.orElseThrow(
            () ->
                new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Replication scheduler not configured"));
    if (revision < 0
        || policy.getDestinations() == null
        || policy.getTableProperties() == null
        || policy.getDatabaseName() == null
        || policy.getTableName() == null) {
      throw new ResponseStatusException(
          HttpStatus.BAD_REQUEST, "Incomplete replication policy change");
    }
    TableDto table =
        TableDto.builder()
            .tableUuid(tableUuid)
            .databaseName(policy.getDatabaseName())
            .tableId(policy.getTableName())
            .tableProperties(policy.getTableProperties())
            .build();
    analyzer.analyze(table, revision, policy.getDestinations());
    runner.scheduleForTable(tableUuid);
  }
}
