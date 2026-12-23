package com.linkedin.openhouse.jobs.repository;

import com.google.common.collect.ImmutableMap;
import com.linkedin.openhouse.housetables.client.api.JobApi;
import com.linkedin.openhouse.housetables.client.model.CreateUpdateEntityRequestBodyJob;
import com.linkedin.openhouse.housetables.client.model.EntityResponseBodyJob;
import com.linkedin.openhouse.housetables.client.model.GetAllEntityResponseBodyJob;
import com.linkedin.openhouse.housetables.client.model.Job;
import com.linkedin.openhouse.internal.catalog.repository.HtsRetryUtils;
import com.linkedin.openhouse.jobs.dto.mapper.JobsMapper;
import com.linkedin.openhouse.jobs.model.JobDto;
import com.linkedin.openhouse.jobs.model.JobDtoPrimaryKey;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryTimeoutException;
import com.linkedin.openhouse.jobs.repository.exception.JobsInternalRepositoryUnavailableException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableCallerException;
import com.linkedin.openhouse.jobs.repository.exception.JobsTableConcurrentUpdateException;
import io.netty.resolver.dns.DnsNameResolverTimeoutException;
import java.time.Duration;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.retry.support.RetryTemplateBuilder;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class JobsInternalRepositoryImpl implements JobsInternalRepository {

  @Autowired private JobApi jobApi;

  @Autowired private JobsMapper jobsMapper;

  private volatile RetryTemplate retryTemplate;

  /**
   * The request timeout is decided based on retry template logic and server side gateway timeout of
   * 60 sec. The retry template has retry max attempt of 3 with 2 secs delay (with delay multiplier
   * as attempt increases) between each retry. So the overall retry process should complete within
   * 60 sec.
   */
  private static final int REQUEST_TIMEOUT_SECONDS = 17;

  /**
   * The retry policy of this template shall only allow retry on exceptions under
   * com.linkedin.openhouse.jobs.repository.exception
   */
  public synchronized RetryTemplate getHtsRetryTemplate() {
    if (retryTemplate == null) {
      RetryTemplateBuilder builder = new RetryTemplateBuilder();
      // Timeout on Mono block/blockOptional method throws java.lang.IllegalStateException on
      // timeout
      // hence retry is added for IllegalStateException
      retryTemplate =
          builder
              .maxAttempts(HtsRetryUtils.MAX_RETRY_ATTEMPT)
              .customBackoff(HtsRetryUtils.DEFAULT_HTS_BACKOFF_POLICY)
              .retryOn(JobsInternalRepositoryTimeoutException.class)
              .retryOn(JobsInternalRepositoryUnavailableException.class)
              .retryOn(IllegalStateException.class)
              .build();
    }
    return retryTemplate;
  }

  @Override
  public JobDto save(JobDto entity)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    CreateUpdateEntityRequestBodyJob createUpdateEntityRequestBodyJob =
        new CreateUpdateEntityRequestBodyJob();
    createUpdateEntityRequestBodyJob.setEntity(
        jobsMapper.toJob(entity).version(getCurrentVersion(entity.getJobId()).orElse(null)));

    return executeWithRetry(
            () ->
                jobApi
                    .putJob(createUpdateEntityRequestBodyJob)
                    .map(EntityResponseBodyJob::getEntity)
                    .mapNotNull(jobsMapper::toJobDto)
                    .onErrorResume(WebClientResponseException.NotFound.class, e -> Mono.empty())
                    .blockOptional(Duration.ofSeconds(REQUEST_TIMEOUT_SECONDS)))
        .get();
  }

  @Override
  public Optional<JobDto> findById(JobDtoPrimaryKey jobDtoPrimaryKey)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    return executeWithRetry(
        () ->
            jobApi
                .getJob(jobDtoPrimaryKey.getJobId())
                .map(EntityResponseBodyJob::getEntity)
                .mapNotNull(jobsMapper::toJobDto)
                .switchIfEmpty(Mono.empty())
                .onErrorResume(WebClientResponseException.NotFound.class, e -> Mono.empty())
                .blockOptional(Duration.ofSeconds(REQUEST_TIMEOUT_SECONDS)));
  }

  @Override
  public Iterable<JobDto> findAll()
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    return executeWithRetry(
            () ->
                jobApi
                    .getAllJobs(ImmutableMap.of())
                    .map(GetAllEntityResponseBodyJob::getResults)
                    .flatMapMany(Flux::fromIterable)
                    .map(jobsMapper::toJobDto)
                    .onErrorResume(WebClientResponseException.NotFound.class, e -> Mono.empty())
                    .collectList()
                    .blockOptional(Duration.ofSeconds(REQUEST_TIMEOUT_SECONDS)))
        .get();
  }

  private <T> T executeWithRetry(Supplier<T> htsCall)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    RetryCallback<T, Exception> retryCallback =
        context -> {
          try {
            return htsCall.get();
          } catch (IllegalStateException e) {
            throw e;
          } catch (RuntimeException e) {
            throw handleHtsHttpError(Exceptions.unwrap(e));
          }
        };
    try {
      return getHtsRetryTemplate().execute(retryCallback);
    } catch (JobsInternalRepositoryTimeoutException
        | JobsInternalRepositoryUnavailableException
        | JobsTableCallerException
        | JobsTableConcurrentUpdateException
        | RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new IllegalStateException("Unexpected checked exception from HTS retry execution", e);
    }
  }

  private Optional<String> getCurrentVersion(String jobId) {
    return getHtsRetryTemplate()
        .execute(
            context ->
                jobApi
                    .getJob(jobId)
                    .map(EntityResponseBodyJob::getEntity)
                    .mapNotNull(Job::getVersion)
                    .switchIfEmpty(Mono.empty())
                    .onErrorResume(WebClientResponseException.NotFound.class, e -> Mono.empty())
                    .blockOptional(Duration.ofSeconds(REQUEST_TIMEOUT_SECONDS)));
  }

  /**
   * Layer to map web client exceptions {@link WebClientResponseException} to Jobs-table typed
   * exceptions compatible in the context of {@link JobsInternalRepository} actions
   */
  private RuntimeException handleHtsHttpError(Throwable e)
      throws JobsInternalRepositoryTimeoutException, JobsInternalRepositoryUnavailableException,
          JobsTableCallerException, JobsTableConcurrentUpdateException {
    if (e instanceof WebClientResponseException.Conflict) {
      throw new JobsTableConcurrentUpdateException(e.getMessage(), e);
    } else if (e instanceof WebClientResponseException.BadRequest
        || e instanceof WebClientResponseException.Forbidden
        || e instanceof WebClientResponseException.Unauthorized
        || e instanceof WebClientResponseException.TooManyRequests) {
      throw new JobsTableCallerException(
          "[Client side failure]Error status code for HTS:"
              + ((WebClientResponseException) e).getStatusCode(),
          e);
    } else if (e instanceof WebClientResponseException.InternalServerError
        || e instanceof WebClientResponseException.ServiceUnavailable
        || e instanceof WebClientResponseException.BadGateway) {
      throw new JobsInternalRepositoryUnavailableException(
          "[Server side failure]Error status code for HTS:"
              + ((WebClientResponseException) e).getStatusCode(),
          e);
    } else if (e instanceof WebClientResponseException.GatewayTimeout) {
      throw new JobsInternalRepositoryTimeoutException(
          "Cannot determine if HTS has persisted the proposed change", e);
    } else if (ExceptionUtils.indexOfThrowable(e, DnsNameResolverTimeoutException.class)
        != -1) { // DnsNameResolverTimeoutException appears nested within exception causes and
      // ExceptionUtils class is used to match the occurrence of this failure. Retry is done
      // for this failure using existing retry template.
      throw new JobsInternalRepositoryTimeoutException(
          "HTS service could not be resolved due to DNS lookup timeout", e);
    } else {
      return new RuntimeException("UNKNOWN and unhandled failure from HTS:", e);
    }
  }
}
