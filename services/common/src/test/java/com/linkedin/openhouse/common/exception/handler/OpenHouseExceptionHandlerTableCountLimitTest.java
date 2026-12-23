package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.TableCountLimitExceededException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerTableCountLimitTest {

  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void tableCountLimitExceededReturnsUnprocessableEntityResponse() {
    String message =
        "Database db has 10 live tables, reaching the configured limit of 10. "
            + "Drop unused tables or contact the table owners before creating or restoring another table.";
    ResponseEntity<ErrorResponseBody> response =
        handler.handleTableCountLimitExceeded(new TableCountLimitExceededException(message));

    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, body.getStatus());
    assertEquals("Unprocessable Entity", body.getError());
    assertEquals(message, body.getMessage());
    assertNotNull(body.getStacktrace());
    assertEquals("Not Available", body.getCause());
  }
}
