package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.NoSuchEntityException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerNoSuchEntityTest {
  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void noSuchEntityMapsToHttp404() {
    ResponseEntity<ErrorResponseBody> response =
        handler.handleEntityNotFound(new NoSuchEntityException("job", "job-123"));

    assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    ErrorResponseBody body = response.getBody();
    assertNotNull(body);
    assertEquals(HttpStatus.NOT_FOUND, body.getStatus());
    assertEquals(HttpStatus.NOT_FOUND.getReasonPhrase(), body.getError());
    assertEquals("job job-123 cannot be found", body.getMessage());
    assertEquals("Not Available", body.getCause());
    assertNotNull(body.getStacktrace());
  }
}
