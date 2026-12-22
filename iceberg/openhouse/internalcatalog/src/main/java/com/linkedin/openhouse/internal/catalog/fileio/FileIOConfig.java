package com.linkedin.openhouse.internal.catalog.fileio;

import com.linkedin.openhouse.cluster.storage.Storage;
import com.linkedin.openhouse.cluster.storage.StorageManager;
import com.linkedin.openhouse.cluster.storage.StorageType;
import java.util.Map;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.azure.adlsv2.ADLSFileIO;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Configures the FileIO beans for storages configured in {@link StorageManager}
 *
 * <p>Each storage type should have a corresponding FileIO bean defined in this class. The return
 * value of the bean is null if the storage type is not configured. The return class of the bean is
 * the FileIO implementation for the respective storage type. If conflicting class could be returned
 * for the same storage type, the bean name should be annotated with Qualifier to distinguish
 * between them.
 */
@Slf4j
@Configuration
public class FileIOConfig {

  @Autowired StorageManager storageManager;

  /**
   * Provides the HdfsFileIO bean for HDFS storage type
   *
   * @return HdfsFileIO bean for HDFS storage type, or null if HDFS storage type is not configured
   */
  @Bean("HdfsFileIO")
  HadoopFileIO provideHdfsFileIO() {
    Optional<Storage> storage = storageManager.findStorage(StorageType.HDFS);
    if (!storage.isPresent()) {
      log.debug("HDFS storage type is not configured");
      return null;
    }
    FileSystem fs = (FileSystem) storage.get().getClient().getNativeClient();
    return new HadoopFileIO(fs.getConf());
  }

  /**
   * Provides the HdfsFileIO bean for Local storage type
   *
   * @return HdfsFileIO bean for Local storage type, or null if Local storage type is not configured
   */
  @Bean("LocalFileIO")
  FileIO provideLocalFileIO() {
    Optional<Storage> storage = storageManager.findStorage(StorageType.LOCAL);
    if (!storage.isPresent()) {
      log.debug("Local storage type is not configured");
      return null;
    }
    FileSystem fs = (FileSystem) storage.get().getClient().getNativeClient();
    return new HadoopFileIO(fs.getConf());
  }

  /**
   * Provides the S3FileIO bean for S3 storage type
   *
   * @return S3FileIO bean for S3 storage type, or null if S3 storage type is not configured
   */
  @Bean("S3FileIO")
  S3FileIO provideS3FileIO() {
    Optional<Storage> storage = storageManager.findStorage(StorageType.S3);
    if (!storage.isPresent()) {
      log.debug("S3 storage type is not configured");
      return null;
    }
    try {
      S3Client s3 = (S3Client) storage.get().getClient().getNativeClient();
      return new S3FileIO(() -> s3);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "S3 storage configured but could not initialize S3FileIO: " + e.getMessage(), e);
    }
  }

  /**
   * Provides the ADLSFileIO bean for ADLS storage type
   *
   * @return ADLSFileIO bean for ADLS storage type, or null if ADLS storage type is not configured
   */
  @Bean
  ADLSFileIO provideADLSFileIO() {
    Optional<Storage> storage = storageManager.findStorage(StorageType.ADLS);
    if (!storage.isPresent()) {
      log.debug("ADLS storage type is not configured");
      return null;
    }
    try {
      ADLSFileIO fileIO = new ADLSFileIO();
      Map<String, String> props = storage.get().getProperties();
      fileIO.initialize(props);
      return fileIO;
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "ADLS storage configured but could not initialize ADLSFileIO: " + e.getMessage(), e);
    }
  }
}
