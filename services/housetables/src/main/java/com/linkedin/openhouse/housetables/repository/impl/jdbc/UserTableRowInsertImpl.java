package com.linkedin.openhouse.housetables.repository.impl.jdbc;

import com.linkedin.openhouse.housetables.model.UserTableRow;
import javax.persistence.EntityManager;
import javax.persistence.PersistenceContext;
import org.springframework.transaction.annotation.Transactional;

class UserTableRowInsertImpl implements UserTableRowInsert {

  @PersistenceContext private EntityManager entityManager;

  /**
   * A null version makes Hibernate treat the row as transient, so persist issues an INSERT rather
   * than the merge that {@code save} picks for a row carrying a version.
   */
  @Override
  @Transactional
  public UserTableRow insertTable(UserTableRow row) {
    UserTableRow newRow = row.toBuilder().version(null).build();
    entityManager.persist(newRow);
    entityManager.flush();
    return newRow;
  }
}
