package com.linkedin.openhouse.optimizer.scheduler.client;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;

/** Posts to a local HTTP server standing in for the Jobs Service and checks the job it receives. */
class JobsServiceClientTest {

  @Test
  void launchSubmitsTheTablesAndOperationsOfABatch() throws Exception {
    List<String> requestBodies = new CopyOnWriteArrayList<>();
    HttpServer jobsService = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    jobsService.createContext(
        "/jobs",
        exchange -> {
          try (InputStream body = exchange.getRequestBody()) {
            requestBodies.add(new String(body.readAllBytes(), StandardCharsets.UTF_8));
          }
          byte[] response = "{\"jobId\":\"job-1\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    jobsService.start();
    Optional<String> jobId;
    try {
      JobsServiceClient client =
          new JobsServiceClient(
              WebClient.create("http://localhost:" + jobsService.getAddress().getPort()),
              "LocalHadoopCluster");

      jobId =
          client.launch(
              "snapshot-expiration-batch-1",
              "SNAPSHOT_EXPIRATION_BATCH",
              "svc-openhouse",
              List.of("db1.t1", "db1.t2"),
              List.of("op-1", "op-2"),
              "http://optimizer");
    } finally {
      jobsService.stop(0);
    }

    assertThat(jobId).contains("job-1");
    assertThat(requestBodies).hasSize(1);
    ObjectMapper mapper = new ObjectMapper();
    assertThat(mapper.readTree(requestBodies.get(0)))
        .isEqualTo(
            mapper.readTree(
                "{\"jobName\":\"snapshot-expiration-batch-1\","
                    + "\"clusterId\":\"LocalHadoopCluster\","
                    + "\"jobConf\":{\"jobType\":\"SNAPSHOT_EXPIRATION_BATCH\","
                    + "\"proxyUser\":\"svc-openhouse\","
                    + "\"args\":[\"--tableNames\",\"db1.t1,db1.t2\","
                    + "\"--operationIds\",\"op-1,op-2\","
                    + "\"--resultsEndpoint\",\"http://optimizer\"]}}"));
  }

  @Test
  void launchForDatabasesSubmitsTheDatabasesDeadlineAndWarning() throws Exception {
    List<String> requestBodies = new CopyOnWriteArrayList<>();
    HttpServer jobsService = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    jobsService.createContext(
        "/jobs",
        exchange -> {
          try (InputStream body = exchange.getRequestBody()) {
            requestBodies.add(new String(body.readAllBytes(), StandardCharsets.UTF_8));
          }
          byte[] response = "{\"jobId\":\"job-1\"}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          exchange.getResponseBody().write(response);
          exchange.close();
        });
    jobsService.start();
    Optional<String> jobId;
    try {
      JobsServiceClient client =
          new JobsServiceClient(
              WebClient.create("http://localhost:" + jobsService.getAddress().getPort()),
              "LocalHadoopCluster");

      jobId =
          client.launchForDatabases(
              "snapshot-expiration-reconciliation-db1",
              "SNAPSHOT_EXPIRATION_RECONCILIATION",
              "svc-openhouse",
              List.of("db1"),
              "http://optimizer",
              Duration.ofHours(48),
              Duration.ofHours(24));
    } finally {
      jobsService.stop(0);
    }

    assertThat(jobId).contains("job-1");
    assertThat(requestBodies).hasSize(1);
    ObjectMapper mapper = new ObjectMapper();
    assertThat(mapper.readTree(requestBodies.get(0)))
        .isEqualTo(
            mapper.readTree(
                "{\"jobName\":\"snapshot-expiration-reconciliation-db1\","
                    + "\"clusterId\":\"LocalHadoopCluster\","
                    + "\"jobConf\":{\"jobType\":\"SNAPSHOT_EXPIRATION_RECONCILIATION\","
                    + "\"proxyUser\":\"svc-openhouse\","
                    + "\"args\":[\"--databases\",\"db1\","
                    + "\"--resultsEndpoint\",\"http://optimizer\","
                    + "\"--deadlineHours\",\"48\",\"--warningHours\",\"24\"]}}"));
  }
}
