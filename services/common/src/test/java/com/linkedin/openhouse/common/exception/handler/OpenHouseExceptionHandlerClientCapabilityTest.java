package com.linkedin.openhouse.common.exception.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.linkedin.openhouse.common.api.spec.ErrorResponseBody;
import com.linkedin.openhouse.common.exception.ClientCapabilityMissingException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

class OpenHouseExceptionHandlerClientCapabilityTest {

  private final OpenHouseExceptionHandler handler = new OpenHouseExceptionHandler();

  @Test
  void clientCapabilityMissingReturnsUnprocessableEntityResponse() {
    String message =
        "CLIENT_CAPABILITY_MISSING: db.tbl requires the column-defaults capability, which this"
            + " client does not declare.";
    ResponseEntity<ErrorResponseBody> response =
        handler.handleClientCapabilityMissing(new ClientCapabilityMissingException(message));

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
