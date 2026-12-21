package com.linkedin.openhouse.jobs.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.util.ReflectionTestUtils;

class MainApplicationConfigTest {

  @Test
  void houseTablesClientTrustsConfiguredKeystoreTruststore(@TempDir Path directory)
      throws Exception {
    String password = "changeit";
    String keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool").toString();
    List<List<String>> keytoolCommands =
        Stream.of(
                Stream.of(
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
                    "PKCS12"),
                Stream.of(
                    "-exportcert",
                    "-rfc",
                    "-alias",
                    "server",
                    "-keystore",
                    "server.p12",
                    "-file",
                    "server.pem"),
                Stream.of(
                    "-importcert",
                    "-noprompt",
                    "-alias",
                    "server",
                    "-file",
                    "server.pem",
                    "-keystore",
                    "truststore.jks",
                    "-storetype",
                    "JKS"))
            .map(
                arguments ->
                    Stream.concat(
                            Stream.concat(Stream.of(keytool), arguments),
                            Stream.of("-storepass", password))
                        .collect(Collectors.toList()))
            .collect(Collectors.toList());
    for (List<String> command : keytoolCommands) {
      Process process =
          new ProcessBuilder(command).directory(directory.toFile()).inheritIO().start();
      assertEquals(0, process.waitFor(), String.join(" ", command));
    }

    KeyStore serverKeyStore = KeyStore.getInstance("PKCS12");
    try (InputStream input = Files.newInputStream(directory.resolve("server.p12"))) {
      serverKeyStore.load(input, password.toCharArray());
    }
    KeyManagerFactory keyManagerFactory =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagerFactory.init(serverKeyStore, password.toCharArray());
    SSLContext serverSslContext = SSLContext.getInstance("TLS");
    serverSslContext.init(keyManagerFactory.getKeyManagers(), null, null);

    try (MockWebServer server = new MockWebServer()) {
      server.useHttps(serverSslContext.getSocketFactory(), false);
      server.enqueue(
          new MockResponse()
              .setHeader("Content-Type", "application/json")
              .setBody("{\"entity\":{\"jobId\":\"job-1\"}}"));
      server.start();
      ClusterProperties properties = mock(ClusterProperties.class);
      when(properties.getClusterHouseTablesBaseUri())
          .thenReturn("https://localhost:" + server.getPort());
      when(properties.getClusterHouseTablesTruststoreLocation())
          .thenReturn(directory.resolve("truststore.jks").toString());
      MainApplicationConfig configuration = new MainApplicationConfig();
      ReflectionTestUtils.setField(configuration, "clusterProperties", properties);
      assertEquals(
          "job-1",
          configuration
              .provideApiInstance()
              .getJob("job-1")
              .toFuture()
              .get(30, TimeUnit.SECONDS)
              .getEntity()
              .getJobId());
    }
  }
}
