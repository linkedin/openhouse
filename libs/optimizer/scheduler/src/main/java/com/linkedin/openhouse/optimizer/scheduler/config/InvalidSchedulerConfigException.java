package com.linkedin.openhouse.optimizer.scheduler.config;

/** Scheduler settings that cannot launch the jobs they enable. */
public class InvalidSchedulerConfigException extends Exception {
  public InvalidSchedulerConfigException(String message) {
    super(message);
  }
}
