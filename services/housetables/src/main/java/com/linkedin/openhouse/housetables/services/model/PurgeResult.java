package com.linkedin.openhouse.housetables.services.model;

/** The outcome of a purge of one soft deleted version of a user table. */
public enum PurgeResult {
  /** The version had expired and was deleted. */
  DELETED,
  /** No version exists for the key. */
  NOT_FOUND,
  /** The version exists but has not expired, or has no purgeAfterMs, so it was kept. */
  NOT_EXPIRED
}
