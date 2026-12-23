package com.linkedin.openhouse.optimizer.analyzer;

/**
 * Snapshot expiration settings the analyzer rejects: a deadline over 72 hours, or a backstop,
 * minimum interval or failure backoff cap at least as long as the deadline.
 */
public class InvalidSnapshotExpirationConfigException extends Exception {
  public InvalidSnapshotExpirationConfigException(String message) {
    super(message);
  }
}
