package com.linkedin.openhouse.javaclient;

import org.apache.iceberg.catalog.Namespace;

/** Namespace metadata could not be read; the cause carries the rejection or transport failure. */
public class NamespaceMetadataReadException extends Exception {
  public NamespaceMetadataReadException(Namespace namespace, RuntimeException cause) {
    super("Failed to read namespace metadata for " + namespace, cause);
  }
}
