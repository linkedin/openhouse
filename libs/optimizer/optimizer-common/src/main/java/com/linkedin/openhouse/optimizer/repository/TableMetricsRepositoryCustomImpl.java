package com.linkedin.openhouse.optimizer.repository;

import com.linkedin.openhouse.optimizer.db.TableMetricsRow;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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

  private static final String INSERT_IGNORE_PREFIX =
      "INSERT IGNORE INTO table_metrics "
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
      executeBatch(rows.subList(start, end), INSERT_PREFIX, ON_DUPLICATE_SUFFIX);
    }
    entityManager.clear();
  }

  @Override
  @Transactional
  public void insertIgnoreAll(List<TableMetricsRow> rows) {
    if (rows == null || rows.isEmpty()) {
      return;
    }
    for (int start = 0; start < rows.size(); start += MAX_BATCH_SIZE) {
      int end = Math.min(start + MAX_BATCH_SIZE, rows.size());
      executeBatch(rows.subList(start, end), INSERT_IGNORE_PREFIX, "");
    }
  }

  @Override
  @Transactional(readOnly = true)
  public AgeBucketSummary summarizeAgeBuckets(
      String source, String metric, Instant now, List<Duration> windows) {
    List<String> selects = new ArrayList<>();
    selects.add("COUNT(r)");
    selects.add(sumWhen("r.value IS NOT NULL AND r.value <= 0.0"));
    for (int i = 0; i < windows.size(); i++) {
      selects.add(sumWhen("r.observedAt >= :t" + i));
      selects.add(
          sumWhen("r.observedAt >= :t" + i + " AND (r.value IS NULL OR r.value >= :ms" + i + ")"));
    }
    String jpql =
        "SELECT "
            + String.join(", ", selects)
            + " FROM TableMetricsRow r WHERE r.source = :source AND r.metric = :metric";

    Query query = entityManager.createQuery(jpql);
    query.setParameter("source", source);
    query.setParameter("metric", metric);
    for (int i = 0; i < windows.size(); i++) {
      Instant cutoff = now.minus(windows.get(i));
      query.setParameter("t" + i, cutoff);
      query.setParameter("ms" + i, (double) cutoff.toEpochMilli());
    }

    Object[] cols = (Object[]) query.getSingleResult();
    int col = 0;
    long total = toLong(cols[col++]);
    long broken = toLong(cols[col++]);
    Map<Duration, BucketCount> byWindow = new LinkedHashMap<>();
    for (Duration window : windows) {
      byWindow.put(window, new BucketCount(toLong(cols[col++]), toLong(cols[col++])));
    }
    return new AgeBucketSummary(total, broken, byWindow);
  }

  private static String sumWhen(String predicate) {
    return "COALESCE(SUM(CASE WHEN " + predicate + " THEN 1L ELSE 0L END), 0L)";
  }

  private static long toLong(Object value) {
    return ((Number) value).longValue();
  }

  private void executeBatch(List<TableMetricsRow> batch, String prefix, String suffix) {
    String sql =
        prefix + String.join(", ", Collections.nCopies(batch.size(), ROW_PLACEHOLDER)) + suffix;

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
