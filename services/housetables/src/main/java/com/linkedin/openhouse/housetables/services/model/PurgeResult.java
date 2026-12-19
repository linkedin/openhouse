package com.linkedin.openhouse.housetables.services.model;

/** The outcome of a purge of one soft deleted version of a user table. */
public enum PurgeResult {
  /** The version had expired and was deleted. */
  DELETED,
  /**
   * No soft deleted version exists for the key: it was never soft deleted, or a purge or restore
   * already removed it. A live table with the same name does not change this result.
   */
  NOT_FOUND,
  /** The version exists but has not expired, so it was kept. */
  NOT_EXPIRED
}
