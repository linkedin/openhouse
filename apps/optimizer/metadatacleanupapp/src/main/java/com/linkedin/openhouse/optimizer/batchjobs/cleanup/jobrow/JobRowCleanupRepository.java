package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import java.util.List;

/**
 * Reads and deletes expired rows of the HouseTables {@code job_row} table. A job is expired if it
 * was created before {@code cutoffMs}, whatever its state.
 */
public interface JobRowCleanupRepository {

  /** Returns up to {@code limit} expired job ids greater than {@code afterJobId}, in order. */
  List<String> findExpiredJobIds(String afterJobId, long cutoffMs, int limit);

  /**
   * Deletes the jobs in {@code jobIds} that are still expired, and returns the number of rows
   * deleted.
   */
  int deleteExpiredJobs(List<String> jobIds, long cutoffMs);
}
