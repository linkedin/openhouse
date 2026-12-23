package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.housetables.api.spec.model.Job;
import com.linkedin.openhouse.housetables.api.spec.model.JobKey;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;

/**
 * Invocation of generic type {@link HouseTablesApiHandler} using {@link Job} as the entity type.
 */
public interface JobTableHtsApiHandler extends HouseTablesApiHandler<JobKey, Job> {

  @Override
  ApiResponse<EntityResponseBody<Job>> getEntity(JobKey key)
      throws RequestValidationFailureException;

  @Override
  ApiResponse<Void> deleteEntity(JobKey key) throws RequestValidationFailureException;

  @Override
  ApiResponse<EntityResponseBody<Job>> putEntity(Job entity)
      throws EntityConcurrentModificationException, RequestValidationFailureException;

  @Override
  ApiResponse<Void> renameEntity(Job fromEntity, Job toEntity);
}
