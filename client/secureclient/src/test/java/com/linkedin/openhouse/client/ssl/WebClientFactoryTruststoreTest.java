package com.linkedin.openhouse.client.ssl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

class WebClientFactoryTruststoreTest {

  private static final String PASSWORD = "changeit";
  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  @Test
  void keystoreTruststoreTrustsServerIssuedByItsCa(@TempDir Path directory) throws Exception {
    Path authority = createCertificateAuthority(directory.resolve("ca"));
    Path truststore = directory.resolve("truststore.jks");
    keytool(
        directory,
        "-importcert",
        "-noprompt",
        "-alias",
        "ca",
        "-file",
        authority.resolve("ca.pem").toString(),
        "-keystore",
        truststore.toString(),
        "-storetype",
        "JKS",
        "-storepass",
        PASSWORD);
    DisposableServer server = startHttpsServer(issueServerKeyStore(authority, "localhost"));
    try {
      assertEquals(HttpStatus.OK, requestStatus(truststore, "localhost", server.port()));
    } finally {
      server.disposeNow();
    }
  }

  @Test
  void pemTruststoreTrustsServerIssuedByItsCa(@TempDir Path directory) throws Exception {
    Path authority = createCertificateAuthority(directory.resolve("ca"));
    DisposableServer server = startHttpsServer(issueServerKeyStore(authority, "localhost"));
    try {
      assertEquals(
          HttpStatus.OK, requestStatus(authority.resolve("ca.pem"), "localhost", server.port()));
    } finally {
      server.disposeNow();
    }
  }

  @Test
  void serverCertificateForAnotherHostnameIsRejected(@TempDir Path directory) throws Exception {
    Path authority = createCertificateAuthority(directory.resolve("ca"));
    DisposableServer server =
        startHttpsServer(issueServerKeyStore(authority, "other.openhouse.test"));
    try {
      WebClientRequestException exception =
          assertThrows(
              WebClientRequestException.class,
              () -> requestStatus(authority.resolve("ca.pem"), "localhost", server.port()));
      assertTrue(exception.getCause() instanceof SSLHandshakeException, exception.toString());
      assertTrue(
          exception.getCause().getMessage().contains("No subject alternative DNS name"),
          exception.getCause().getMessage());
    } finally {
      server.disposeNow();
    }
  }

  @Test
  void serverIssuedByUntrustedCaIsRejected(@TempDir Path directory) throws Exception {
    Path trustedAuthority = createCertificateAuthority(directory.resolve("trusted"));
    Path serverAuthority = createCertificateAuthority(directory.resolve("server"));
    DisposableServer server = startHttpsServer(issueServerKeyStore(serverAuthority, "localhost"));
    try {
      WebClientRequestException exception =
          assertThrows(
              WebClientRequestException.class,
              () -> requestStatus(trustedAuthority.resolve("ca.pem"), "localhost", server.port()));
      assertTrue(exception.getCause() instanceof SSLHandshakeException, exception.toString());
      assertTrue(
          exception.getCause().getMessage().contains("PKIX path building failed"),
          exception.getCause().getMessage());
    } finally {
      server.disposeNow();
    }
  }

  private static HttpStatus requestStatus(Path truststore, String host, int port) throws Exception {
    WebClient webClient =
        TablesApiClientFactory.getInstance()
            .createApiClient(
                String.format("https://%s:%d", host, port), null, truststore.toString())
            .getWebClient();
    return webClient.get().uri("/").retrieve().toBodilessEntity().block(TIMEOUT).getStatusCode();
  }

  /**
   * Writes a CA key pair to ca.p12 and its certificate to ca.pem in the directory. The CA name
   * includes the directory name so that two CAs in one test are distinct issuers.
   */
  private static Path createCertificateAuthority(Path directory) throws Exception {
    Files.createDirectories(directory);
    keytool(
        directory,
        "-genkeypair",
        "-alias",
        "ca",
        "-keyalg",
        "RSA",
        "-dname",
        "CN=OpenHouse Test CA " + directory.getFileName(),
        "-ext",
        "bc:c",
        "-validity",
        "2",
        "-keystore",
        "ca.p12",
        "-storetype",
        "PKCS12",
        "-storepass",
        PASSWORD);
    keytool(
        directory,
        "-exportcert",
        "-rfc",
        "-alias",
        "ca",
        "-keystore",
        "ca.p12",
        "-storepass",
        PASSWORD,
        "-file",
        "ca.pem");
    return directory;
  }

  /** Returns a PKCS12 keystore holding a server key and its certificate chain, issued by the CA. */
  private static Path issueServerKeyStore(Path authority, String hostname) throws Exception {
    Path serverKeyStore = authority.resolve("server.p12");
    keytool(
        authority,
        "-genkeypair",
        "-alias",
        "server",
        "-keyalg",
        "RSA",
        "-dname",
        "CN=" + hostname,
        "-keystore",
        "server.p12",
        "-storetype",
        "PKCS12",
        "-storepass",
        PASSWORD);
    keytool(
        authority,
        "-certreq",
        "-alias",
        "server",
        "-keystore",
        "server.p12",
        "-storepass",
        PASSWORD,
        "-file",
        "server.csr");
    keytool(
        authority,
        "-gencert",
        "-rfc",
        "-alias",
        "ca",
        "-keystore",
        "ca.p12",
        "-storepass",
        PASSWORD,
        "-validity",
        "2",
        "-ext",
        "san=dns:" + hostname,
        "-infile",
        "server.csr",
        "-outfile",
        "server.pem");
    keytool(
        authority,
        "-importcert",
        "-noprompt",
        "-alias",
        "ca",
        "-file",
        "ca.pem",
        "-keystore",
        "server.p12",
        "-storepass",
        PASSWORD);
    keytool(
        authority,
        "-importcert",
        "-alias",
        "server",
        "-file",
        "server.pem",
        "-keystore",
        "server.p12",
        "-storepass",
        PASSWORD);
    return serverKeyStore;
  }

  private static DisposableServer startHttpsServer(Path serverKeyStore) throws Exception {
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (InputStream input = Files.newInputStream(serverKeyStore)) {
      keyStore.load(input, PASSWORD.toCharArray());
    }
    KeyManagerFactory keyManagerFactory =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagerFactory.init(keyStore, PASSWORD.toCharArray());
    SslContext sslContext = SslContextBuilder.forServer(keyManagerFactory).build();
    return HttpServer.create()
        .host("127.0.0.1")
        .port(0)
        .secure(spec -> spec.sslContext(sslContext))
        .handle((request, response) -> response.sendString(Mono.just("ok")))
        .bindNow(TIMEOUT);
  }

  private static void keytool(Path directory, String... arguments)
      throws IOException, InterruptedException {
    List<String> command =
        Stream.concat(
                Stream.of(Paths.get(System.getProperty("java.home"), "bin", "keytool").toString()),
                Arrays.stream(arguments))
            .collect(Collectors.toList());
    Process process = new ProcessBuilder(command).directory(directory.toFile()).inheritIO().start();
    assertEquals(0, process.waitFor());
  }
}
