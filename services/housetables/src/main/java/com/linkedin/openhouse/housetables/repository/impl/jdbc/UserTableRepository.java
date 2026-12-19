package com.linkedin.openhouse.housetables.repository.impl.jdbc;

import com.linkedin.openhouse.housetables.model.UserTableRow;

/** User table repository operations that Spring Data cannot derive from a query method. */
public interface UserTableRepository {

  /**
   * Inserts the row as new and flushes, so a row already at the key fails this call instead of
   * being merged into, or failing later at commit.
   *
   * @param row the row to insert; its version is ignored and the store assigns a new one
   * @return the inserted row
   * @throws org.springframework.dao.DuplicateKeyException only if a row already occupies the key.
   *     Any other failure propagates as its usual translated {@link
   *     org.springframework.dao.DataAccessException}, so a caller can map the collision without
   *     masking other faults.
   */
  UserTableRow insertTable(UserTableRow row);
}
