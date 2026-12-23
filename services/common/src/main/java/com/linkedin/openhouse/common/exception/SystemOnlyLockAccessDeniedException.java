package com.linkedin.openhouse.common.exception;

/** An otherwise-authorized data operation was denied by an active SYSTEM_ONLY lock. */
public class SystemOnlyLockAccessDeniedException extends Exception {
  public SystemOnlyLockAccessDeniedException(String message) {
    super(message);
  }
}
