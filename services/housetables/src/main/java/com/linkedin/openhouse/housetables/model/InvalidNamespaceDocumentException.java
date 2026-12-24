package com.linkedin.openhouse.housetables.model;

/** The replacement document does not identify the stored namespace. */
public class InvalidNamespaceDocumentException extends Exception {
  public InvalidNamespaceDocumentException() {
    super("Invalid namespace document");
  }
}
