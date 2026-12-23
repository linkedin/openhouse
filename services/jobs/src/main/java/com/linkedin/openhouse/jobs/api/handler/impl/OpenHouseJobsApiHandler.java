package com.linkedin.openhouse.jobs.api.handler.impl;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.JobEngineException;
import com.linkedin.openhouse.common.exception.JobStateConflictException;
import com.linkedin.openhouse.common.exception.NoSuchJobException;
import com.linkedin.openhouse.jobs.api.handler.JobsApiHandler;
import com.linkedin.openhouse.jobs.api.spec.request.CreateJobRequestBody;
import com.linkedin.openhouse.jobs.api.spec.response.JobResponseBody;
import com.linkedin.openhouse.jobs.api.validator.JobsApiValidator;
import com.linkedin.openhouse.jobs.dto.mapper.JobsMapper;
import com.linkedin.openhouse.jobs.model.JobDto;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryTimeoutException;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryUnavailableException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableCallerException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableConcurrentUpdateException;
import com.linkedin.openhouse.jobs.services.JobsService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class OpenHouseJobsApiHandler implements JobsApiHandler {
  @Autowired private JobsApiValidator apiValidator;
  @Autowired private JobsService service;
  @Autowired private JobsMapper mapper;

  @Override
  public ApiResponse<JobResponseBody> get(String jobId)
      throws NoSuchJobException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException {
    return ApiResponse.<JobResponseBody>builder()
        .httpStatus(HttpStatus.OK)
        .responseBody(mapper.toGetJobResponseBody(service.get(jobId)))
        .build();
  }

  @Override
  public ApiResponse<JobResponseBody> create(CreateJobRequestBody createJobRequestBody)
      throws JobEngineException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException {
    apiValidator.validateCreateJob(createJobRequestBody);
    JobDto jobDto = service.create(createJobRequestBody);
    return ApiResponse.<JobResponseBody>builder()
        .httpStatus(HttpStatus.CREATED)
        .responseBody(mapper.toGetJobResponseBody(jobDto))
        .build();
  }

  @Override
  public ApiResponse<Void> cancel(String jobId)
      throws JobStateConflictException, NoSuchJobException, JobEngineException,
          JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    service.cancel(jobId);
    return ApiResponse.<Void>builder().httpStatus(HttpStatus.NO_CONTENT).build();
  }
}
