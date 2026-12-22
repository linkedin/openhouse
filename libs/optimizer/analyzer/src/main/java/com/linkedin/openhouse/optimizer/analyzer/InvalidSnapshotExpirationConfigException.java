package com.linkedin.openhouse.optimizer.analyzer;

/** Snapshot expiration knobs that cannot meet the deadline even when every job succeeds. */
public class InvalidSnapshotExpirationConfigException extends Exception {
  public InvalidSnapshotExpirationConfigException(String message) {
    super(message);
  }
}
