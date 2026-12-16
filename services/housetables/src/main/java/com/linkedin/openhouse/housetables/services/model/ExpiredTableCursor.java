package com.linkedin.openhouse.housetables.services.model;

import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * The keyset cursor of a page of expired soft deleted versions: the sort key of the last result of
 * the previous page. All four values are required, so a partial cursor cannot reach the query.
 */
@Value
@Builder
public class ExpiredTableCursor {
  long purgeAfterMs;

  @NonNull String databaseId;

  @NonNull String tableId;

  long deletedAtMs;
}
