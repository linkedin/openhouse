package com.linkedin.openhouse.housetables.services.model;

import com.linkedin.openhouse.housetables.dto.model.UserTableDto;
import java.util.List;
import java.util.Optional;
import lombok.Builder;
import lombok.NonNull;
import lombok.Value;

/** A page of expired soft deleted versions. */
@Value
@Builder
public class ExpiredTablesPage {
  @NonNull List<UserTableDto> results;

  /** The cursor of the next page, or empty if this is the last page. */
  @NonNull Optional<ExpiredTableCursor> next;
}
