package com.linkedin.openhouse.jobs.services.livy;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.linkedin.openhouse.cluster.metrics.micrometer.MetricsReporter;
import com.linkedin.openhouse.common.exception.JobEngineException;
import com.linkedin.openhouse.common.metrics.MetricsConstant;
import com.linkedin.openhouse.jobs.services.BatchJobInfo;
import com.linkedin.openhouse.jobs.services.HouseJobHandle;
import com.linkedin.openhouse.jobs.services.JobInfo;
import io.netty.handler.timeout.ReadTimeoutException;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.reactive.function.client.WebClient;

/** Implementation of {@link HouseJobHandle} for Livy API. */
@AllArgsConstructor
@Slf4j
public class LivyJobHandle implements HouseJobHandle {
  private final WebClient client;
  private final String executionId;
  private static final MetricsReporter METRICS_REPORTER = MetricsReporter.of("jobs_handle");

  @Override
  public void cancel() throws JobEngineException {
    METRICS_REPORTER.runWithStats(
        () -> {
          ResponseEntity<String> response;
          try {
            response =
                client
                    .delete()
                    .uri("/batches/" + executionId)
                    .exchangeToMono(clientResponse -> clientResponse.toEntity(String.class))
                    .block();
          } catch (ReadTimeoutException ex) {
            throw new JobEngineException("Engine server timeout", ex);
          }
          if (response == null) {
            throw new JobEngineException("Could not cancel job");
          }
          HttpStatus status = response.getStatusCode();
          if (status.is5xxServerError()) {
            throw new JobEngineException("Engine server unavailable");
          }
          if (!HttpStatus.OK.equals(status)) {
            throw new JobEngineException("Could not cancel job");
          }
        },
        MetricsConstant.CANCEL);
  }

  @Override
  public JobInfo getInfo() throws JobEngineException {
    return METRICS_REPORTER.callWithStats(
        () -> {
          ResponseEntity<String> response =
              client
                  .get()
                  .uri("/batches/" + executionId)
                  .exchangeToMono(clientResponse -> clientResponse.toEntity(String.class))
                  .block();
          if (response == null) {
            throw new JobEngineException("Could not get job info");
          }
          HttpStatus status = response.getStatusCode();
          if (status.is5xxServerError()) {
            throw new JobEngineException("Engine server unavailable");
          }
          if (!HttpStatus.OK.equals(status)) {
            throw new JobEngineException("Could not get job info");
          }
          JsonObject data = new Gson().fromJson(response.getBody(), JsonObject.class);
          log.debug(data.toString());
          return BatchJobInfo.of(data);
        },
        MetricsConstant.GET);
  }

  // for testing
  public String getExecutionId() {
    return executionId;
  }
}
