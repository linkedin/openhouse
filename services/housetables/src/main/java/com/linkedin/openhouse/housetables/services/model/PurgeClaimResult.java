package com.linkedin.openhouse.housetables.services.model;

/** The outcome of a purge claim on one soft deleted version of a user table. */
public enum PurgeClaimResult {
  /** The version had expired and is now claimed, or was already claimed. No restore can take it. */
  CLAIMED,
  /**
   * No soft deleted version exists for the key: it was never soft deleted, or a purge or restore
   * already removed it.
   */
  NOT_FOUND,
  /** The version exists but has not expired, so it was not claimed. */
  NOT_EXPIRED
}
