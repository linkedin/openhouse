package com.linkedin.openhouse.tables.config;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.housetables.client.api.NamespaceApi;
import com.linkedin.openhouse.housetables.client.model.CreateNamespaceRequestBody;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class NamespaceApiTransportTest {
  private static final String KEYSTORE_PASSWORD = "changeit";

  @Test
  void legacyTableClientRetainsNumericStringCoercion() throws Exception {
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body =
              "{\"pageResults\":{\"content\":[{\"tableId\":1}]}}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try {
            exchange.getResponseBody().write(body);
          } finally {
            exchange.close();
          }
        });
    server.start();
    try {
      ClusterProperties properties = mock(ClusterProperties.class);
      when(properties.getClusterHouseTablesBaseUri())
          .thenReturn("http://localhost:" + server.getAddress().getPort());
      MainApplicationConfig configuration = new MainApplicationConfig();
      ReflectionTestUtils.setField(configuration, "clusterProperties", properties);
      assertEquals(
          "1",
          configuration
              .provideApiInstance()
              .getPaginatedUserTables(Collections.emptyMap(), 0, 1, "tableId")
              .toFuture()
              .get(10, TimeUnit.SECONDS)
              .getPageResults()
              .getContent()
              .get(0)
              .getTableId());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void resetAfterReceivingMutationSendsOneRequest() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    AtomicInteger received = new AtomicInteger();
    try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress())) {
      server.setSoTimeout(10000);
      Future<?> resetter =
          executor.submit(
              () -> {
                try (Socket connection = server.accept()) {
                  connection.setSoTimeout(10000);
                  BufferedReader reader =
                      new BufferedReader(
                          new InputStreamReader(
                              connection.getInputStream(), StandardCharsets.US_ASCII));
                  assertTrue(reader.readLine().startsWith("POST /hts/namespaces "));
                  // Read the headers before resetting an established request
                  // connection.
                  reader.lines().takeWhile(line -> !line.isEmpty()).count();
                  received.incrementAndGet();
                  connection.setSoLinger(true, 0);
                }
                return null;
              });
      ClusterProperties properties = mock(ClusterProperties.class);
      when(properties.getClusterHouseTablesBaseUri())
          .thenReturn("http://127.0.0.1:" + server.getLocalPort());
      MainApplicationConfig configuration = new MainApplicationConfig();
      ReflectionTestUtils.setField(configuration, "clusterProperties", properties);
      NamespaceApi namespaceApi = configuration.provideNamespaceApiInstance();
      assertThrows(
          ExecutionException.class,
          () ->
              namespaceApi
                  .createNamespace(new CreateNamespaceRequestBody().namespaceName("foo"))
                  .toFuture()
                  .get(10, TimeUnit.SECONDS));
      resetter.get(10, TimeUnit.SECONDS);
      assertEquals(1, received.get());
    } finally {
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void houseTablesClientTrustsConfiguredKeystoreTruststore(@TempDir Path directory)
      throws Exception {
    Path truststore = createLocalhostCertificate(directory);
    HttpsServer server = startHttpsServer(directory.resolve("server.p12"));
    try {
      ClusterProperties properties = mock(ClusterProperties.class);
      when(properties.getClusterHouseTablesBaseUri())
          .thenReturn("https://localhost:" + server.getAddress().getPort());
      when(properties.getClusterHouseTablesTruststoreLocation()).thenReturn(truststore.toString());
      MainApplicationConfig configuration = new MainApplicationConfig();
      ReflectionTestUtils.setField(configuration, "clusterProperties", properties);
      assertEquals(
          "1",
          configuration
              .provideApiInstance()
              .getPaginatedUserTables(Collections.emptyMap(), 0, 1, "tableId")
              .toFuture()
              .get(30, TimeUnit.SECONDS)
              .getPageResults()
              .getContent()
              .get(0)
              .getTableId());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void houseTablesClientWithoutTruststoreUsesJvmDefaultTruststore(@TempDir Path directory)
      throws Exception {
    createLocalhostCertificate(directory);
    HttpsServer server = startHttpsServer(directory.resolve("server.p12"));
    try {
      ClusterProperties properties = mock(ClusterProperties.class);
      when(properties.getClusterHouseTablesBaseUri())
          .thenReturn("https://localhost:" + server.getAddress().getPort());
      MainApplicationConfig configuration = new MainApplicationConfig();
      ReflectionTestUtils.setField(configuration, "clusterProperties", properties);
      ExecutionException exception =
          assertThrows(
              ExecutionException.class,
              () ->
                  configuration
                      .provideApiInstance()
                      .getPaginatedUserTables(Collections.emptyMap(), 0, 1, "tableId")
                      .toFuture()
                      .get(30, TimeUnit.SECONDS));
      assertTrue(
          exception.getCause().getCause() instanceof SSLHandshakeException, exception.toString());
    } finally {
      server.stop(0);
    }
  }

  /**
   * Writes a self-signed localhost server key and certificate to server.p12, and returns a JKS
   * truststore that holds the certificate.
   */
  private static Path createLocalhostCertificate(Path directory) throws Exception {
    keytool(
        directory,
        "-genkeypair",
        "-alias",
        "server",
        "-keyalg",
        "RSA",
        "-dname",
        "CN=localhost",
        "-ext",
        "san=dns:localhost",
        "-validity",
        "2",
        "-keystore",
        "server.p12",
        "-storetype",
        "PKCS12",
        "-storepass",
        KEYSTORE_PASSWORD);
    keytool(
        directory,
        "-exportcert",
        "-rfc",
        "-alias",
        "server",
        "-keystore",
        "server.p12",
        "-storepass",
        KEYSTORE_PASSWORD,
        "-file",
        "server.pem");
    keytool(
        directory,
        "-importcert",
        "-noprompt",
        "-alias",
        "server",
        "-file",
        "server.pem",
        "-keystore",
        "truststore.jks",
        "-storetype",
        "JKS",
        "-storepass",
        KEYSTORE_PASSWORD);
    return directory.resolve("truststore.jks");
  }

  private static HttpsServer startHttpsServer(Path serverKeyStore) throws Exception {
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    try (InputStream input = Files.newInputStream(serverKeyStore)) {
      keyStore.load(input, KEYSTORE_PASSWORD.toCharArray());
    }
    KeyManagerFactory keyManagerFactory =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagerFactory.init(keyStore, KEYSTORE_PASSWORD.toCharArray());
    SSLContext sslContext = SSLContext.getInstance("TLS");
    sslContext.init(keyManagerFactory.getKeyManagers(), null, null);
    HttpsServer server =
        HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.setHttpsConfigurator(new HttpsConfigurator(sslContext));
    server.createContext(
        "/",
        exchange -> {
          byte[] body =
              "{\"pageResults\":{\"content\":[{\"tableId\":1}]}}".getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, body.length);
          try {
            exchange.getResponseBody().write(body);
          } finally {
            exchange.close();
          }
        });
    server.start();
    return server;
  }

  private static void keytool(Path directory, String... arguments) throws Exception {
    List<String> command =
        Stream.concat(
                Stream.of(Paths.get(System.getProperty("java.home"), "bin", "keytool").toString()),
                Arrays.stream(arguments))
            .collect(Collectors.toList());
    Process process = new ProcessBuilder(command).directory(directory.toFile()).inheritIO().start();
    assertEquals(0, process.waitFor());
  }
}
