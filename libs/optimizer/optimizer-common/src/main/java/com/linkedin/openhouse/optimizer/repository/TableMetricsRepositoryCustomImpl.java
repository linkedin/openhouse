package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import javax.persistence.EntityManager;
import javax.persistence.PersistenceContext;
import javax.persistence.Query;
import org.hibernate.jpa.TypedParameterValue;
import org.hibernate.type.StandardBasicTypes;
import org.springframework.transaction.annotation.Transactional;

/**
 * Custom fragment implementing atomic multi-row {@code INSERT ... ON DUPLICATE KEY UPDATE} and
 * dynamic cumulative age-bucket aggregation for {@link TableMetricsRepository}.
 */
public class TableMetricsRepositoryCustomImpl implements TableMetricsRepositoryCustom {

  private static final int MAX_BATCH_SIZE = 500;

  private static final String INSERT_PREFIX =
      "INSERT INTO table_metrics "
          + "(table_uuid, source, metric, database_name, table_name, value, unit, observed_at, job_id) "
          + "VALUES ";

  private static final String ROW_PLACEHOLDER = "(?, ?, ?, ?, ?, ?, ?, ?, ?)";

  // Guard every payload column against stale out-of-order writes and assign observed_at LAST so
  // every IF() comparison reads the stored observed_at (MySQL evaluates assignments left-to-right).
  private static final String ON_DUPLICATE_SUFFIX =
      " ON DUPLICATE KEY UPDATE "
          + "database_name = IF(VALUES(observed_at) >= observed_at, VALUES(database_name), database_name), "
          + "table_name = IF(VALUES(observed_at) >= observed_at, VALUES(table_name), table_name), "
          + "value = IF(VALUES(observed_at) >= observed_at, VALUES(value), value), "
          + "unit = IF(VALUES(observed_at) >= observed_at, VALUES(unit), unit), "
          + "job_id = IF(VALUES(observed_at) >= observed_at, VALUES(job_id), job_id), "
          + "observed_at = IF(VALUES(observed_at) >= observed_at, VALUES(observed_at), observed_at)";

  @PersistenceContext private EntityManager entityManager;

  @Override
  @Transactional
  public void upsertAll(List<TableMetricsRow> rows) {
    if (rows == null || rows.isEmpty()) {
      return;
    }
    for (int start = 0; start < rows.size(); start += MAX_BATCH_SIZE) {
      int end = Math.min(start + MAX_BATCH_SIZE, rows.size());
      executeBatch(rows.subList(start, end));
    }
    entityManager.clear();
  }

  @Override
  @Transactional(readOnly = true)
  public AgeBucketSummary summarizeAgeBuckets(
      String source, String metric, Instant now, List<Duration> windows) {
    int n = windows.size();
    StringBuilder jpql =
        new StringBuilder(
            "SELECT COUNT(r), "
                + "COALESCE(SUM(CASE WHEN r.value IS NOT NULL AND r.value <= 0.0 THEN 1L ELSE 0L END), 0L)");
    for (int i = 0; i < n; i++) {
      jpql.append(", COALESCE(SUM(CASE WHEN r.observedAt >= :t")
          .append(i)
          .append(" THEN 1L ELSE 0L END), 0L)");
    }
    for (int i = 0; i < n; i++) {
      jpql.append(", COALESCE(SUM(CASE WHEN r.observedAt >= :t")
          .append(i)
          .append(" AND (r.value IS NULL OR r.value >= :ms")
          .append(i)
          .append(") THEN 1L ELSE 0L END), 0L)");
    }
    jpql.append(" FROM TableMetricsRow r WHERE r.source = :source AND r.metric = :metric");

    Query query = entityManager.createQuery(jpql.toString());
    query.setParameter("source", source);
    query.setParameter("metric", metric);
    for (int i = 0; i < n; i++) {
      Instant cutoff = now.minus(windows.get(i));
      query.setParameter("t" + i, cutoff);
      query.setParameter("ms" + i, (double) cutoff.toEpochMilli());
    }

    Object[] cols = (Object[]) query.getSingleResult();
    long total = ((Number) cols[0]).longValue();
    long broken = ((Number) cols[1]).longValue();
    long[] observed = new long[n];
    long[] compliant = new long[n];
    for (int i = 0; i < n; i++) {
      observed[i] = ((Number) cols[2 + i]).longValue();
      compliant[i] = ((Number) cols[2 + n + i]).longValue();
    }
    return new AgeBucketSummary(total, broken, observed, compliant);
  }

  private void executeBatch(List<TableMetricsRow> batch) {
    String sql =
        INSERT_PREFIX
            + String.join(", ", Collections.nCopies(batch.size(), ROW_PLACEHOLDER))
            + ON_DUPLICATE_SUFFIX;

    Query query = entityManager.createNativeQuery(sql);
    int paramIdx = 1;
    for (TableMetricsRow row : batch) {
      query.setParameter(paramIdx++, row.getTableUuid());
      query.setParameter(paramIdx++, row.getSource());
      query.setParameter(paramIdx++, row.getMetric());
      query.setParameter(paramIdx++, row.getDatabaseName());
      query.setParameter(paramIdx++, row.getTableName());
      query.setParameter(
          paramIdx++, new TypedParameterValue(StandardBasicTypes.DOUBLE, row.getValue()));
      query.setParameter(paramIdx++, row.getUnit());
      query.setParameter(paramIdx++, Timestamp.from(row.getObservedAt()));
      query.setParameter(
          paramIdx++, new TypedParameterValue(StandardBasicTypes.STRING, row.getJobId()));
    }
    query.executeUpdate();
  }
}
