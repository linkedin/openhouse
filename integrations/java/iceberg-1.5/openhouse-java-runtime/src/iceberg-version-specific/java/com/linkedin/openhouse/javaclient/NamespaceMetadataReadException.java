package com.linkedin.openhouse.javaclient;

import org.apache.iceberg.catalog.Namespace;

/** Namespace metadata could not be read; the cause is the matching Iceberg exception. */
public class NamespaceMetadataReadException extends Exception {
  private final RuntimeException icebergFailure;

  NamespaceMetadataReadException(Namespace namespace, RuntimeException icebergFailure) {
    super("Failed to read namespace metadata for " + namespace, icebergFailure);
    this.icebergFailure = icebergFailure;
  }

  /** The exception {@link OpenHouseCatalog#loadNamespaceMetadata} throws for this failure. */
  RuntimeException icebergFailure() {
    return icebergFailure;
  }
}
