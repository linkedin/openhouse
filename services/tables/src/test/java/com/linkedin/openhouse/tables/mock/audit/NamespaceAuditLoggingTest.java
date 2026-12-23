package com.linkedin.openhouse.tables.mock.audit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.common.audit.AuditHandler;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.internal.catalog.repository.HouseNamespaceRepository;
import com.linkedin.openhouse.tables.audit.NamespaceAuditAspect;
import com.linkedin.openhouse.tables.audit.model.NamespaceAuditEvent;
import com.linkedin.openhouse.tables.mock.logging.Log4j2LogCapture;
import com.linkedin.openhouse.tables.services.NamespacesService;
import com.linkedin.openhouse.tables.services.NamespacesServiceImpl;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.ResolvableType;

class NamespaceAuditLoggingTest {
  @Test
  void defaultHandlerLogsWhoCreatedTheNamespaceWithoutItsProperties()
      throws AlreadyExistsException, RequestValidationFailureException {
    AspectJProxyFactory factory =
        new AspectJProxyFactory(
            new NamespacesServiceImpl(
                mock(HouseNamespaceRepository.class), mock(AuthorizationUtils.class)));
    factory.addAspect(
        new NamespaceAuditAspect(
            mock(ClusterProperties.class),
            new DefaultListableBeanFactory()
                .getBeanProvider(
                    ResolvableType.forClassWithGenerics(
                        AuditHandler.class, NamespaceAuditEvent.class))));
    NamespacesService service = factory.getProxy();
    try (Log4j2LogCapture capture = new Log4j2LogCapture()) {
      service.createNamespace("Finance", Map.of("private-key", "private-value"), "alice");
      String event =
          capture
              .renderedEvents()
              .lines()
              .filter(line -> line.startsWith("Namespace audit: "))
              .findFirst()
              .orElseThrow();
      assertTrue(event.contains("\"user\":\"alice\""));
      assertTrue(event.contains("\"namespace\":\"Finance\""));
      assertTrue(event.contains("\"operationType\":\"CREATE\""));
      assertFalse(event.contains("private-key"));
      assertFalse(event.contains("private-value"));
    }
  }
}
