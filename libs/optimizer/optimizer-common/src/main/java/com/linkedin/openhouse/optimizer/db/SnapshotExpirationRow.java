package com.linkedin.openhouse.optimizer.db;

import java.time.Instant;
import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.Index;
import javax.persistence.Table;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * JPA entity for a table's latest snapshot expiration assessment.
 *
 * <p>Written from each commit's assessment and from later reassessments of the same metadata. A row
 * is replaced only by an assessment of the same or newer metadata, so a delayed commit notification
 * cannot overwrite what a later commit reported.
 */
@Entity
@Table(
    name = "snapshot_expiration",
    indexes = {
      @Index(name = "idx_se_expirable_since", columnList = "expirable_since"),
      @Index(name = "idx_se_next_due_at", columnList = "next_due_at")
    })
@Getter
@EqualsAndHashCode
@Builder(toBuilder = true)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor(access = AccessLevel.PROTECTED)
public class SnapshotExpirationRow {

  /** Stable Iceberg table UUID. Primary key. */
  @Id
  @Column(name = "table_uuid", nullable = false, length = 36)
  private String tableUuid;

  @Column(name = "database_name", nullable = false, length = 128)
  private String databaseName;

  @Column(name = "table_name", nullable = false, length = 128)
  private String tableName;

  /** When the assessed metadata was committed. */
  @Column(name = "metadata_updated_at", nullable = false, columnDefinition = "TIMESTAMP(6)")
  private Instant metadataUpdatedAt;

  @Column(name = "assessed_at", nullable = false, columnDefinition = "TIMESTAMP(6)")
  private Instant assessedAt;

  /** Earliest moment among items removable at assessment; null when nothing was removable. */
  @Column(name = "expirable_since", columnDefinition = "TIMESTAMP(6)")
  private Instant expirableSince;

  /** When the next item becomes removable if the table does not change; null when none will. */
  @Column(name = "next_due_at", columnDefinition = "TIMESTAMP(6)")
  private Instant nextDueAt;

  /** Whether a retained snapshot removed data that an older retained snapshot still references. */
  @Column(name = "retained_deletes", nullable = false)
  private boolean retainedDeletes;
}
