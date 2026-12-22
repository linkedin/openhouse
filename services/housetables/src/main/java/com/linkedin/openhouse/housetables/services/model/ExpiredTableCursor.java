package com.linkedin.openhouse.housetables.services.model;

import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/**
 * The cursor of a scan of expired soft deleted versions: the cutoff that the first page set, and
 * the sort key of the last result of the previous page. All values are required, so a partial
 * cursor cannot reach the query.
 */
@Value
@Builder
public class ExpiredTableCursor {
  /** The cutoff of the scan. Every page uses it, so the scan sees one fixed set of versions. */
  long expiredAsOfMs;

  long purgeAfterMs;

  @NonNull String databaseId;

  @NonNull String tableId;

  long deletedAtMs;
}
