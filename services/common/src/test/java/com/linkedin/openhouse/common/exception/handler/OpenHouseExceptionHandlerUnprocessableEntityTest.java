package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import com.linkedin.openhouse.common.exception.UnprocessableEntityException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerUnprocessableEntityTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void tableCountLimitExceededMapsToHttp422() {
    String message = "Database db has 2 live tables, reaching the configured limit of 2.";
    ResponseEntity<ErrorResponseBody> response =
        handler.handleTableCountLimitExceeded(new TableCountLimitExceededException(message));

    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, body.getStatus());
    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY.getReasonPhrase(), body.getError());
    assertEquals(message, body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }

  @Test
  void unprocessableEntityMapsToHttp422() {
    String message = "Soft deleted user table db.tbl has not expired and cannot be purged";
    ResponseEntity<ErrorResponseBody> response =
        handler.handleUnprocessableEntity(new UnprocessableEntityException(message));

    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, body.getStatus());
    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY.getReasonPhrase(), body.getError());
    assertEquals(message, body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
