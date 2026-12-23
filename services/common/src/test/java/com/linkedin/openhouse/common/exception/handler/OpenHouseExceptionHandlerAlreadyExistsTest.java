package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerAlreadyExistsTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void alreadyExistsMapsToHttp409() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityExists(new AlreadyExistsException("Table", "db1.tbl1"));

    assertEquals(HttpStatus.CONFLICT, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.CONFLICT, body.getStatus());
    assertEquals(HttpStatus.CONFLICT.getReasonPhrase(), body.getError());
    assertEquals("Table db1.tbl1 already exists", body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }

  @Test
  void alreadyExistsWithCausePreservesCauseMessage() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityExists(
            new AlreadyExistsException("Namespace", "ns1", new RuntimeException("duplicate key")));

    assertEquals(HttpStatus.CONFLICT, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals("Namespace ns1 already exists", body.getMessage());
    assertEquals("duplicate key", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
