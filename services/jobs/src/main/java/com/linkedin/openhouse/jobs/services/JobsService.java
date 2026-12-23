package com.linkedin.openhouse.jobs.services;

import com.linkedin.openhouse.common.exception.JobEngineException;
import com.linkedin.openhouse.common.exception.JobStateConflictException;
import com.linkedin.openhouse.common.exception.NoSuchJobException;
import com.linkedin.openhouse.jobs.api.spec.request.CreateJobRequestBody;
import com.linkedin.openhouse.jobs.model.JobDto;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryTimeoutException;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryUnavailableException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableCallerException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableConcurrentUpdateException;

/** Service interface for implementing /jobs endpoint. */
public interface JobsService {
  /**
   * Given a jobId, return a {@link JobDto}
   *
   * @param jobId a unique job identifier
   * @return JobDto Job object with given jobId
   */
  JobDto get(String jobId)
      throws NoSuchJobException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException;

  /**
   * Given a {@link CreateJobRequestBody}, create a new Job resource.
   *
   * @param createJobRequestBody request body to create Job object from
   * @return Saved Job object {@link JobDto}
   */
  JobDto create(CreateJobRequestBody createJobRequestBody)
      throws JobEngineException, JobsInternalRepositoryTimeoutException,
          JobsInternalRepositoryUnavailableException, JobsTableCallerException,
          JobsTableConcurrentUpdateException;

  /**
   * Cancel job with given jobId. Does nothing if it's in a terminal state (failed, succeeded,
   * cancelled).
   *
   * @param jobId unique job identifier
   */
  void cancel(String jobId)
      throws JobStateConflictException, NoSuchJobException, JobEngineException,
          JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException;
}
