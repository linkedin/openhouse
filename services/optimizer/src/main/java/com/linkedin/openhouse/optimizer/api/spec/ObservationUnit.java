package com.linkedin.openhouse.optimizer.api.spec;

import com.linkedin.openhouse.optimizer.model.ObservationUnitDto;

/** Unit for a worker-reported table observation measurement. */
public enum ObservationUnit {
  /** Duration in milliseconds (e.g. {@code overdue_time}). */
  MS,

  /** Size in bytes (e.g. {@code overdue_bytes}). */
  BYTES,

  /** Dimensionless count (e.g. file counts). */
  COUNT;

  /** Convert to the internal-model counterpart. */
  public ObservationUnitDto toModel() {
    return ObservationUnitDto.valueOf(name());
  }

  /** Build the wire-API enum from the internal-model counterpart. */
  public static ObservationUnit fromModel(ObservationUnitDto v) {
    return v == null ? null : ObservationUnit.valueOf(v.name());
  }
}
