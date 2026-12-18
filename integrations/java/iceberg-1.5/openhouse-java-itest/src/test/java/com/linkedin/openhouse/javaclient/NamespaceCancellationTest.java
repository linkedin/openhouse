package com.linkedin.openhouse.javaclient;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.SocketPolicy;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.RESTException;
import org.junit.jupiter.api.Test;

class NamespaceCancellationTest {
  @Test
  void interruptedMutationReturnsWithItsCauseAndInterruptFlag() throws Exception {
    try (MockWebServer service = new MockWebServer()) {
      service.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
      OpenHouseCatalog catalog = new OpenHouseCatalog();
      Map<String, String> properties = new HashMap<>();
      properties.put(CatalogProperties.URI, service.url("/").toString());
      catalog.initialize("test", properties);
      AtomicReference<RESTException> failure = new AtomicReference<>();
      AtomicBoolean interrupted = new AtomicBoolean();
      Thread worker =
          new Thread(
              () -> {
                try {
                  catalog.dropNamespace(Namespace.of("db"));
                } catch (RESTException e) {
                  failure.set(e);
                  interrupted.set(Thread.currentThread().isInterrupted());
                }
              });
      worker.start();
      try {
        assertNotNull(service.takeRequest(5, TimeUnit.SECONDS));
        worker.interrupt();
        worker.join(5000);
        assertFalse(worker.isAlive());
        assertNotNull(failure.get());
        assertNotNull(failure.get().getCause());
        assertTrue(interrupted.get());
      } finally {
        worker.interrupt();
        worker.join(5000);
      }
    }
  }
}
