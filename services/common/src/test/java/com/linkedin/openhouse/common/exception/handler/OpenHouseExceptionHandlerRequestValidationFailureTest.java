package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerRequestValidationFailureTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void requestValidationFailureMapsToHttp400() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleBadRequest(new RequestValidationFailureException("invalid request"));

    assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.BAD_REQUEST, body.getStatus());
    assertEquals(HttpStatus.BAD_REQUEST.getReasonPhrase(), body.getError());
    assertEquals("invalid request", body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }

  @Test
  void requestValidationFailureJoinsMultipleReasons() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleBadRequest(
            new RequestValidationFailureException(
                Arrays.asList("databaseId is invalid", "tableId is invalid")));

    assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals("databaseId is invalid; tableId is invalid", body.getMessage());
    assertNotNull(body.getStacktrace());
  }
}
