package com.linkedin.openhouse.optimizer.db;

import java.io.Serializable;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

/** Composite primary key for {@link TableObservationsRow}: {@code (table_uuid, scope, metric)}. */
@Getter
@EqualsAndHashCode
@NoArgsConstructor
@AllArgsConstructor
public class TableObservationId implements Serializable {

  private static final long serialVersionUID = 1L;

  private String tableUuid;
  private String scope;
  private String metric;
}
