package com.linkedin.openhouse.javaclient;

import org.apache.iceberg.catalog.Namespace;

/** Namespace metadata could not be read; the cause is the matching Iceberg exception. */
public class NamespaceMetadataReadException extends Exception {
  NamespaceMetadataReadException(Namespace namespace, RuntimeException cause) {
    super("Failed to read namespace metadata for " + namespace, cause);
  }
}
