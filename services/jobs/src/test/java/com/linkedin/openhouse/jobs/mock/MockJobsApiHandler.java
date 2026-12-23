package com.linkedin.openhouse.jobs.mock;

import com.linkedin.openhouse.common.JobState;
import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.JobEngineException;
import com.linkedin.openhouse.common.exception.JobStateConflictException;
import com.linkedin.openhouse.common.exception.NoSuchJobException;
import com.linkedin.openhouse.jobs.api.handler.JobsApiHandler;
import com.linkedin.openhouse.jobs.api.spec.request.CreateJobRequestBody;
import com.linkedin.openhouse.jobs.api.spec.response.JobResponseBody;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryTimeoutException;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryUnavailableException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableCallerException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableConcurrentUpdateException;
import org.springframework.context.annotation.Primary;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
@Primary
public class MockJobsApiHandler implements JobsApiHandler {
  @Override
  public ApiResponse<JobResponseBody> get(String jobId)
      throws NoSuchJobException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException {
    JobResponseBody responseBody =
        RequestConstants.TEST_GET_JOB_RESPONSE_BODY_BUILDER.jobId(jobId).build();
    switch (jobId) {
      case "my_job_4xx":
        throw new NoSuchJobException(jobId);
      case "my_job_500":
        throw new JobsInternalRepositoryTimeoutException(
            "Cannot determine if HTS has persisted the proposed change",
            new RuntimeException("timeout"));
      case "my_job_500_unavailable":
        throw new JobsInternalRepositoryUnavailableException(
            "[Server side failure]Error status code for HTS:503 SERVICE_UNAVAILABLE",
            new RuntimeException("unavailable"));
      case "my_job_500_caller":
        throw new JobsTableCallerException(
            "[Client side failure]Error status code for HTS:400 BAD_REQUEST",
            new RuntimeException("bad request"));
      case "my_job_500_concurrent_update":
        throw new JobsTableConcurrentUpdateException(
            "409 Conflict", new RuntimeException("conflict"));
      case "my_job_2xx":
        return ApiResponse.<JobResponseBody>builder()
            .httpStatus(HttpStatus.OK)
            .responseBody(responseBody)
            .build();
      default:
        return null;
    }
  }

  @Override
  public ApiResponse<JobResponseBody> create(CreateJobRequestBody createJobRequestBody)
      throws JobEngineException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException {
    if (createJobRequestBody.getJobConf() == null) {
      return ApiResponse.<JobResponseBody>builder().httpStatus(HttpStatus.BAD_REQUEST).build();
    }
    JobResponseBody responseBody =
        RequestConstants.TEST_GET_JOB_RESPONSE_BODY_BUILDER
            .jobName(createJobRequestBody.getJobName())
            .jobId(createJobRequestBody.getJobName() + "_id")
            .clusterId(createJobRequestBody.getClusterId())
            .jobConf(createJobRequestBody.getJobConf())
            .build();
    return ApiResponse.<JobResponseBody>builder()
        .httpStatus(HttpStatus.CREATED)
        .responseBody(responseBody)
        .build();
  }

  @Override
  public ApiResponse<Void> cancel(String jobId)
      throws JobStateConflictException, NoSuchJobException, JobEngineException,
          JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    switch (jobId) {
      case "my_job_404":
        throw new NoSuchJobException(jobId);
      case "my_job_409":
        throw new JobStateConflictException(JobState.SUCCEEDED.name(), JobState.CANCELLED.name());
      case "my_job_503":
        throw new JobEngineException("Engine server unavailable");
      case "my_job_2xx":
        return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
      default:
        return null;
    }
  }
}
