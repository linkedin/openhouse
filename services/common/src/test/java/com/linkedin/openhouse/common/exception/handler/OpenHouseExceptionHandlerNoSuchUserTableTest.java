package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.NoSuchUserTableException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerNoSuchUserTableTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void noSuchUserTableMapsToHttp404() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityNotFound(new NoSuchUserTableException("db1", "tbl1"));

    assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.NOT_FOUND, body.getStatus());
    assertEquals(HttpStatus.NOT_FOUND.getReasonPhrase(), body.getError());
    assertEquals("User table db1.tbl1 cannot be found", body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }

  @Test
  void noSuchUserTableWithCausePreservesCauseMessage() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityNotFound(
            new NoSuchUserTableException("db1", "tbl1", new RuntimeException("missing row")));

    assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals("User table db1.tbl1 cannot be found", body.getMessage());
    assertEquals("missing row", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
