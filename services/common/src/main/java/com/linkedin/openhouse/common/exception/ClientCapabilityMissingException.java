package com.linkedin.openhouse.common.exception;

/**
 * Refused a request to a table because the client does not declare a capability the table requires.
 * Maps to 422.
 */
public class ClientCapabilityMissingException extends Exception {

  public ClientCapabilityMissingException(String message) {
    super(message);
  }
}
