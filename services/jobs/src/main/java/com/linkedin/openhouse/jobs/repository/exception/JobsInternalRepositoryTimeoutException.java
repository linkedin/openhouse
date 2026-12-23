package com.linkedin.openhouse.jobs.repository.exception;

/** Exception thrown when contacting HTS timed out. */
public class JobsInternalRepositoryTimeoutException extends Exception {
  public JobsInternalRepositoryTimeoutException(String message, Throwable cause) {
    super(message, cause);
  }
}
