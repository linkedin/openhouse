package com.linkedin.openhouse.optimizer.model;

/**
 * Internal-model enum for the unit of a table observation measurement. Separate from the wire-API
 * and DB enums so each boundary can evolve independently.
 */
public enum ObservationUnitDto {
  /** Duration in milliseconds (e.g. {@code overdue_time}). */
  MS,

  /** Size in bytes (e.g. {@code overdue_bytes}). */
  BYTES,

  /** Dimensionless count (e.g. file counts). */
  COUNT;

  /** Convert to the DB-layer counterpart. */
  public com.linkedin.openhouse.optimizer.db.ObservationUnit toDb() {
    return com.linkedin.openhouse.optimizer.db.ObservationUnit.valueOf(name());
  }

  /** Build the internal-model enum from the DB-layer counterpart. */
  public static ObservationUnitDto fromDb(com.linkedin.openhouse.optimizer.db.ObservationUnit v) {
    return v == null ? null : ObservationUnitDto.valueOf(v.name());
  }
}
