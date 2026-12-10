package com.linkedin.openhouse.housetables.repository.impl.jdbc;

import com.linkedin.openhouse.housetables.model.UserTableRow;

/** Spring Data fragment for an insert that never merges into an existing row. */
public interface UserTableRowInsert {

  /**
   * Inserts the row as new and flushes, so a row already at the key fails this call with {@link
   * org.springframework.dao.DataIntegrityViolationException} instead of being merged into, or
   * failing later at commit.
   *
   * @param row the row to insert; its version is ignored and the store assigns a new one
   * @return the inserted row
   */
  UserTableRow insertTable(UserTableRow row);
}
