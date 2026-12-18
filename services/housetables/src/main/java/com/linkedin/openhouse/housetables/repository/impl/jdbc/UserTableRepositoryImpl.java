package com.linkedin.openhouse.housetables.repository.impl.jdbc;

import com.linkedin.openhouse.housetables.model.UserTableRow;
import java.sql.SQLException;
import javax.persistence.EntityExistsException;
import javax.persistence.EntityManager;
import javax.persistence.PersistenceContext;
import javax.persistence.PersistenceException;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.support.SQLErrorCodeSQLExceptionTranslator;
import org.springframework.jdbc.support.SQLExceptionTranslator;
import org.springframework.transaction.annotation.Transactional;

class UserTableRepositoryImpl implements UserTableRepository {

  @PersistenceContext private EntityManager entityManager;

  /** Classifies by the vendor error code of the configured database, not by SQLSTATE alone. */
  private final SQLExceptionTranslator sqlExceptionTranslator;

  UserTableRepositoryImpl(DataSource dataSource) {
    this.sqlExceptionTranslator = new SQLErrorCodeSQLExceptionTranslator(dataSource);
  }

  /**
   * A null version makes Hibernate treat the row as transient, so persist issues an INSERT rather
   * than the merge that {@code save} picks for a row carrying a version.
   */
  @Override
  @Transactional
  public UserTableRow insertTable(UserTableRow row) {
    UserTableRow newRow = row.toBuilder().version(null).build();
    try {
      entityManager.persist(newRow);
      entityManager.flush();
    } catch (EntityExistsException e) {
      throw keyOccupied(row, e);
    } catch (PersistenceException e) {
      if (isDuplicateKey(e)) {
        throw keyOccupied(row, e);
      }
      throw e;
    }
    return newRow;
  }

  private boolean isDuplicateKey(PersistenceException e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof SQLException) {
        return sqlExceptionTranslator.translate("insertTable", null, (SQLException) cause)
            instanceof DuplicateKeyException;
      }
    }
    return false;
  }

  private static DuplicateKeyException keyOccupied(UserTableRow row, PersistenceException e) {
    return new DuplicateKeyException(
        String.format(
            "A user table row already exists at %s.%s", row.getDatabaseId(), row.getTableId()),
        e);
  }
}
