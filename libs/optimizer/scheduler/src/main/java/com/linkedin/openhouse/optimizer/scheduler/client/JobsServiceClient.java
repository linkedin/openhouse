package com.linkedin.openhouse.optimizer.scheduler.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.reactive.function.client.WebClient;

/**
 * Client for the OpenHouse Jobs Service.
 *
 * <p>Submits one {@code BatchedOrphanFilesDeletionSparkApp} job per bin via {@code POST /jobs}.
 */
@Slf4j
public class JobsServiceClient {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  private final WebClient webClient;
  private final String clusterId;

  public JobsServiceClient(WebClient webClient, String clusterId) {
    this.webClient = webClient;
    this.clusterId = clusterId;
  }

  /**
   * Submit a batched Spark job for the given tables.
   *
   * @param jobName human-readable name for the job
   * @param jobType operation type string (e.g. "ORPHAN_FILES_DELETION")
   * @param proxyUser resolved execution account shared by all tables in the bin
   * @param tableNames fully-qualified table names (db.table)
   * @param operationIds operation UUIDs — parallel to tableNames
   * @param resultsEndpoint base URL the Spark app PATCHes results back to
   * @return job ID if the submission succeeded, empty if an error occurred
   */
  public Optional<String> launch(
      String jobName,
      String jobType,
      String proxyUser,
      List<String> tableNames,
      List<String> operationIds,
      String resultsEndpoint) {
    return submit(
        jobName,
        jobType,
        proxyUser,
        List.of(
            "--tableNames",
            String.join(",", tableNames),
            "--operationIds",
            String.join(",", operationIds),
            "--resultsEndpoint",
            resultsEndpoint));
  }

  /**
   * Launch a snapshot expiration reconciliation job over whole databases, auditing against the
   * analyzer's deadline and warning. Returns the job id, or empty if the Jobs Service did not
   * accept the job.
   */
  public Optional<String> launchForDatabases(
      String jobName,
      String jobType,
      String proxyUser,
      List<String> databases,
      String resultsEndpoint,
      Duration deadline,
      Duration warning) {
    return submit(
        jobName,
        jobType,
        proxyUser,
        List.of(
            "--databases",
            String.join(",", databases),
            "--resultsEndpoint",
            resultsEndpoint,
            "--deadlineHours",
            String.valueOf(deadline.toHours()),
            "--warningHours",
            String.valueOf(warning.toHours())));
  }

  private Optional<String> submit(
      String jobName, String jobType, String proxyUser, List<String> jobArgs) {
    try {
      ObjectNode body = MAPPER.createObjectNode();
      body.put("jobName", jobName);
      body.put("clusterId", clusterId);

      ObjectNode jobConf = body.putObject("jobConf");
      jobConf.put("jobType", jobType);
      jobConf.put("proxyUser", proxyUser);

      ArrayNode args = jobConf.putArray("args");
      jobArgs.forEach(args::add);

      String responseBody =
          webClient
              .post()
              .uri("/jobs")
              .bodyValue(body)
              .retrieve()
              .bodyToMono(String.class)
              .timeout(TIMEOUT)
              .block();

      JsonNode response = MAPPER.readTree(responseBody);
      String jobId = response.path("jobId").asText(null);
      log.info(
          "Jobs service accepted job '{}': jobId={} executionId={} engineType={}",
          jobName,
          jobId,
          response.path("executionId").asText(null),
          response.path("engineType").asText(null));
      return Optional.ofNullable(jobId);
    } catch (Exception e) {
      log.error("Failed to submit job '{}': {}", jobName, e.getMessage());
      return Optional.empty();
    }
  }
}
