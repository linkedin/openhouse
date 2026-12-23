package com.linkedin.openhouse.housetables.mock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import com.linkedin.openhouse.housetables.model.UserTableRowPrimaryKey;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.UserTableHtsJdbcRepository;
import com.linkedin.openhouse.housetables.services.UserTablesServiceImpl;
import org.apache.iceberg.exceptions.NotFoundException;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class UserTablesServiceImplNotFoundTest {

  @Test
  void deleteUserTableTranslatesIcebergNotFoundToNoSuchUserTableException() {
    UserTableHtsJdbcRepository repository = mock(UserTableHtsJdbcRepository.class);
    UserTablesServiceImpl userTablesService = new UserTablesServiceImpl();
    ReflectionTestUtils.setField(userTablesService, "htsJdbcRepository", repository);

    UserTableRowPrimaryKey key =
        UserTableRowPrimaryKey.builder().databaseId("db1").tableId("tbl404").build();
    doThrow(new NotFoundException("missing")).when(repository).deleteTableById(key);

    NoSuchUserTableException exception =
        assertThrows(
            NoSuchUserTableException.class,
            () -> userTablesService.deleteUserTable("db1", "tbl404", false));
    assertEquals("User table db1.tbl404 cannot be found", exception.getMessage());
    assertEquals("missing", exception.getCause().getMessage());
  }
}
