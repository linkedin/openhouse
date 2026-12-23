package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerEntityConcurrentModificationTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void entityConcurrentModificationMapsToHttp409() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityConflict(
            new EntityConcurrentModificationException(
                "db1.tbl1", new RuntimeException("stale version")));

    assertEquals(HttpStatus.CONFLICT, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.CONFLICT, body.getStatus());
    assertEquals(HttpStatus.CONFLICT.getReasonPhrase(), body.getError());
    assertEquals(
        "Entity with key[db1.tbl1] is modified by another process already, nested exception"
            + " message: stale version",
        body.getMessage());
    assertEquals("stale version", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
