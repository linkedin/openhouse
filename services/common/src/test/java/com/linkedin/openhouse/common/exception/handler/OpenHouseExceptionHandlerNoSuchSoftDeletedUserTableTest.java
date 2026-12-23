package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.NoSuchSoftDeletedUserTableException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerNoSuchSoftDeletedUserTableTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void noSuchSoftDeletedUserTableMapsToHttp404() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityNotFound(new NoSuchSoftDeletedUserTableException("db1", "tb1", 1234L));

    assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.NOT_FOUND, body.getStatus());
    assertEquals(HttpStatus.NOT_FOUND.getReasonPhrase(), body.getError());
    assertEquals(
        "Soft deleted user table db1.tb1 with deletedAtMs 1234 cannot be found", body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }

  @Test
  void noSuchSoftDeletedUserTableWithCausePreservesCauseInHttp404() {
    RuntimeException cause = new RuntimeException("missing row");
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityNotFound(
            new NoSuchSoftDeletedUserTableException("db1", "tb1", 1234L, cause));

    assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(
        "Soft deleted user table db1.tb1 with deletedAtMs 1234 cannot be found", body.getMessage());
    assertEquals("missing row", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
