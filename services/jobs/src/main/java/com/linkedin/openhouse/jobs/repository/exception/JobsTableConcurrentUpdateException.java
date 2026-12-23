package com.linkedin.openhouse.jobs.repository.exception;

public class JobsTableConcurrentUpdateException extends Exception {
  public JobsTableConcurrentUpdateException(String message, Throwable cause) {
    super(message, cause);
  }
}
