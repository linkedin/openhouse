package com.linkedin.openhouse.jobs.repository;

import com.linkedin.openhouse.jobs.model.JobDto;
import com.linkedin.openhouse.jobs.model.JobDtoPrimaryKey;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryTimeoutException;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryUnavailableException;
import java.util.Optional;
import org.springframework.stereotype.Repository;

@Repository
public interface JobsInternalRepository {
  JobDto save(JobDto entity)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException;

  Optional<JobDto> findById(JobDtoPrimaryKey jobDtoPrimaryKey)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException;

  Iterable<JobDto> findAll()
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException;
}
