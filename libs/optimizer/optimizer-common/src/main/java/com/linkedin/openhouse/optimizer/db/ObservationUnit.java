package com.linkedin.openhouse.optimizer.db;

/**
 * DB-layer enum for {@code table_observations.unit}. Self-contained inside the {@code db} package
 * so JPA entities never depend on wire-API or internal-model types.
 */
public enum ObservationUnit {
  /** Duration in milliseconds (e.g. {@code overdue_time}). */
  MS,

  /** Size in bytes (e.g. {@code overdue_bytes}). */
  BYTES,

  /** Dimensionless count (e.g. file counts). */
  COUNT
}
