package com.linkedin.openhouse.internal.catalog.view;

/** Rejects an update that changes or omits server-owned view properties. */
public class ViewSystemPropertiesMismatchException extends Exception {
  public ViewSystemPropertiesMismatchException() {
    super("System view properties cannot be added, changed or removed");
  }
}
