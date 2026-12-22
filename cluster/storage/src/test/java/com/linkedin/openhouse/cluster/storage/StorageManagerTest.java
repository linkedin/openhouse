package com.linkedin.openhouse.cluster.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Collections;
import java.util.Optional;
import org.junit.jupiter.api.Test;

public class StorageManagerTest {

  @Test
  public void testFindStorageReturnsConfiguredStorage() {
    Storage s3Storage = mock(Storage.class);
    when(s3Storage.getType()).thenReturn(StorageType.S3);
    when(s3Storage.isConfigured()).thenReturn(true);

    StorageManager storageManager = new StorageManager();
    storageManager.storages = Collections.singletonList(s3Storage);

    Optional<Storage> result = storageManager.findStorage(StorageType.S3);
    assertTrue(result.isPresent());
    assertSame(s3Storage, result.get());
  }

  @Test
  public void testFindStorageReturnsEmptyWhenStorageIsNotConfigured() {
    Storage s3Storage = mock(Storage.class);
    when(s3Storage.getType()).thenReturn(StorageType.S3);
    when(s3Storage.isConfigured()).thenReturn(false);

    StorageManager storageManager = new StorageManager();
    storageManager.storages = Collections.singletonList(s3Storage);

    Optional<Storage> result = storageManager.findStorage(StorageType.S3);
    assertFalse(result.isPresent());
  }

  @Test
  public void testFindStorageReturnsEmptyWhenStorageTypeIsAbsent() {
    Storage localStorage = mock(Storage.class);
    when(localStorage.getType()).thenReturn(StorageType.LOCAL);
    when(localStorage.isConfigured()).thenReturn(true);

    StorageManager storageManager = new StorageManager();
    storageManager.storages = Collections.singletonList(localStorage);

    Optional<Storage> result = storageManager.findStorage(StorageType.ADLS);
    assertFalse(result.isPresent());
  }

  @Test
  public void testGetStorageReturnsConfiguredStorage() {
    Storage localStorage = mock(Storage.class);
    when(localStorage.getType()).thenReturn(StorageType.LOCAL);
    when(localStorage.isConfigured()).thenReturn(false);

    Storage hdfsStorage = mock(Storage.class);
    when(hdfsStorage.getType()).thenReturn(StorageType.HDFS);
    when(hdfsStorage.isConfigured()).thenReturn(true);

    StorageManager storageManager = new StorageManager();
    storageManager.storages = Arrays.asList(localStorage, hdfsStorage);

    assertSame(hdfsStorage, storageManager.getStorage(StorageType.HDFS));
  }

  @Test
  public void testGetStorageThrowsWhenStorageIsNotConfigured() {
    Storage adlsStorage = mock(Storage.class);
    when(adlsStorage.getType()).thenReturn(StorageType.ADLS);
    when(adlsStorage.isConfigured()).thenReturn(false);

    StorageManager storageManager = new StorageManager();
    storageManager.storages = Collections.singletonList(adlsStorage);

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> storageManager.getStorage(StorageType.ADLS));
    assertEquals("No configured storage found for type: adls", thrown.getMessage());
  }
}
