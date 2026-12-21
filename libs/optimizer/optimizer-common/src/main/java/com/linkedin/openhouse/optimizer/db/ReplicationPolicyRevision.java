package com.linkedin.openhouse.optimizer.db;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.Table;

@Entity
@Table(name = "replication_policy_revision")
class ReplicationPolicyRevision {
  @Id
  @Column(name = "table_uuid", length = 36)
  private String tableUuid;

  @Column(nullable = false)
  private long revision;
}
