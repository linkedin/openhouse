package com.linkedin.openhouse.housetables.client.ssl;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.util.Arrays;
import java.util.Optional;
import javax.net.ssl.TrustManagerFactory;

/**
 * Creates client {@link SslContext}s that trust the certificates in a truststore file. The file may
 * be a Java keystore (JKS or PKCS12) or PEM encoded certificates; the format is read from the file
 * content.
 *
 * <p>This lives in the HouseTables client module so that both the services, which cannot depend on
 * the secure client, and the secure client can share it.
 */
public final class TruststoreSslContextFactory {

  private static final byte[] JKS_MAGIC = {(byte) 0xFE, (byte) 0xED, (byte) 0xFE, (byte) 0xED};
  private static final byte DER_SEQUENCE_TAG = 0x30;
  private static final int DER_LONG_FORM_LENGTH_BIT = 0x80;

  private TruststoreSslContextFactory() {}

  /**
   * Creates a client SslContext that trusts the certificates in the truststore. A keystore is read
   * without a password, which is sufficient for trusted certificate entries.
   *
   * @param truststoreLocation path of a JKS keystore, PKCS12 keystore, or PEM certificate file
   * @return SslContext for one way TLS
   * @throws IOException if the file cannot be read or its content cannot be parsed
   * @throws GeneralSecurityException if the keystore cannot be loaded or has no certificates
   *     readable without a password
   */
  public static SslContext createClientSslContext(String truststoreLocation)
      throws IOException, GeneralSecurityException {
    Path truststore = Paths.get(truststoreLocation);
    byte[] content = Files.readAllBytes(truststore);
    Optional<String> keyStoreType = keyStoreType(content);
    if (!keyStoreType.isPresent()) {
      return SslContextBuilder.forClient().trustManager(truststore.toFile()).build();
    }
    KeyStore keyStore = KeyStore.getInstance(keyStoreType.get());
    keyStore.load(new ByteArrayInputStream(content), null);
    if (keyStore.size() == 0) {
      throw new KeyStoreException(
          String.format(
              "Truststore %s has no certificates readable without a password", truststoreLocation));
    }
    TrustManagerFactory trustManagerFactory =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trustManagerFactory.init(keyStore);
    return SslContextBuilder.forClient().trustManager(trustManagerFactory).build();
  }

  /**
   * A PKCS12 keystore is a DER sequence, and it is always longer than 127 bytes, so its length uses
   * the long form. PEM text cannot start with that byte pair.
   */
  private static Optional<String> keyStoreType(byte[] content) {
    if (content.length >= JKS_MAGIC.length
        && Arrays.equals(Arrays.copyOf(content, JKS_MAGIC.length), JKS_MAGIC)) {
      return Optional.of("JKS");
    }
    if (content.length >= 2
        && content[0] == DER_SEQUENCE_TAG
        && (content[1] & DER_LONG_FORM_LENGTH_BIT) != 0) {
      return Optional.of("PKCS12");
    }
    return Optional.empty();
  }
}
