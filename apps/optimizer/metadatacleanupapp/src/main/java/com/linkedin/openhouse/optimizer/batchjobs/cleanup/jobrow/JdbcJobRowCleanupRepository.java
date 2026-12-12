package com.linkedin.openhouse.optimizer.batchjobs.cleanup.jobrow;

import java.util.List;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

/**
 * {@link JobRowCleanupRepository} over JDBC. Each statement runs in its own auto-commit
 * transaction, so a DELETE only holds locks on the rows of one batch.
 */
public class JdbcJobRowCleanupRepository implements JobRowCleanupRepository {

  private static final String FIND_EXPIRED =
      "SELECT job_id FROM job_row WHERE job_id > :afterJobId AND creation_time_ms < :cutoffMs"
          + " ORDER BY job_id LIMIT :limit";

  private static final String DELETE_EXPIRED =
      "DELETE FROM job_row WHERE job_id IN (:jobIds) AND creation_time_ms < :cutoffMs";

  private final NamedParameterJdbcTemplate jdbc;

  public JdbcJobRowCleanupRepository(NamedParameterJdbcTemplate jdbc) {
    this.jdbc = jdbc;
  }

  @Override
  public List<String> findExpiredJobIds(String afterJobId, long cutoffMs, int limit) {
    return jdbc.queryForList(
        FIND_EXPIRED,
        new MapSqlParameterSource()
            .addValue("afterJobId", afterJobId)
            .addValue("cutoffMs", cutoffMs)
            .addValue("limit", limit),
        String.class);
  }

  @Override
  public int deleteExpiredJobs(List<String> jobIds, long cutoffMs) {
    return jdbc.update(
        DELETE_EXPIRED,
        new MapSqlParameterSource().addValue("jobIds", jobIds).addValue("cutoffMs", cutoffMs));
  }
}
