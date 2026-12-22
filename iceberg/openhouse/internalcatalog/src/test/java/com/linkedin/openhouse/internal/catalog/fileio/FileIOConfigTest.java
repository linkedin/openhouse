package com.linkedin.openhouse.internal.catalog.fileio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.cluster.storage.Storage;
import com.linkedin.openhouse.cluster.storage.StorageManager;
import com.linkedin.openhouse.cluster.storage.StorageType;
import com.linkedin.openhouse.cluster.storage.s3.S3StorageClient;
import java.util.Collections;
import java.util.Optional;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

public class FileIOConfigTest {

  @Test
  public void testProvideS3FileIOReturnsNullWhenUnconfigured() {
    StorageManager storageManager = mock(StorageManager.class);
    when(storageManager.findStorage(StorageType.S3)).thenReturn(Optional.empty());

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    assertNull(config.provideS3FileIO());
  }

  @Test
  public void testProvideS3FileIOReturnsFileIOWhenConfigured() {
    StorageManager storageManager = mock(StorageManager.class);
    Storage storage = mock(Storage.class);
    S3StorageClient client = mock(S3StorageClient.class);
    S3Client s3Client = mock(S3Client.class);
    when(storageManager.findStorage(StorageType.S3)).thenReturn(Optional.of(storage));
    doReturn(client).when(storage).getClient();
    when(client.getNativeClient()).thenReturn(s3Client);

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    S3FileIO fileIO = config.provideS3FileIO();
    assertNotNull(fileIO);
  }

  @Test
  public void testProvideS3FileIOPropagatesInitializationFailureWithCause() {
    StorageManager storageManager = mock(StorageManager.class);
    Storage storage = mock(Storage.class);
    IllegalArgumentException rootCause = new IllegalArgumentException("missing AWS region");
    when(storageManager.findStorage(StorageType.S3)).thenReturn(Optional.of(storage));
    when(storage.getClient()).thenThrow(rootCause);

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, config::provideS3FileIO);
    assertEquals(
        "S3 storage configured but could not initialize S3FileIO: missing AWS region",
        thrown.getMessage());
    assertSame(rootCause, thrown.getCause());
  }

  @Test
  public void testProvideADLSFileIOReturnsNullWhenUnconfigured() {
    StorageManager storageManager = mock(StorageManager.class);
    when(storageManager.findStorage(StorageType.ADLS)).thenReturn(Optional.empty());

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    assertNull(config.provideADLSFileIO());
  }

  @Test
  public void testProvideADLSFileIOReturnsFileIOWhenConfigured() {
    StorageManager storageManager = mock(StorageManager.class);
    Storage storage = mock(Storage.class);
    when(storageManager.findStorage(StorageType.ADLS)).thenReturn(Optional.of(storage));
    when(storage.getProperties()).thenReturn(Collections.emptyMap());

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    ADLSFileIO fileIO = config.provideADLSFileIO();
    assertNotNull(fileIO);
  }

  @Test
  public void testProvideADLSFileIOPropagatesInitializationFailureWithCause() {
    StorageManager storageManager = mock(StorageManager.class);
    Storage storage = mock(Storage.class);
    IllegalArgumentException rootCause = new IllegalArgumentException("invalid ADLS properties");
    when(storageManager.findStorage(StorageType.ADLS)).thenReturn(Optional.of(storage));
    when(storage.getProperties()).thenThrow(rootCause);

    FileIOConfig config = new FileIOConfig();
    config.storageManager = storageManager;

    IllegalArgumentException thrown =
        assertThrows(IllegalArgumentException.class, config::provideADLSFileIO);
    assertEquals(
        "ADLS storage configured but could not initialize ADLSFileIO: invalid ADLS properties",
        thrown.getMessage());
    assertSame(rootCause, thrown.getCause());
  }
}
