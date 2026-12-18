package com.linkedin.openhouse.tables.audit;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.common.audit.AuditHandler;
import com.linkedin.openhouse.tables.audit.model.NamespaceAuditEvent;
import com.linkedin.openhouse.tables.audit.model.OperationStatus;
import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

@Slf4j
@Aspect
@Component
public class NamespaceAuditAspect {
  private final ClusterProperties clusterProperties;
  private final AuditHandler<NamespaceAuditEvent> auditHandler;

  public NamespaceAuditAspect(
      ClusterProperties clusterProperties,
      ObjectProvider<AuditHandler<NamespaceAuditEvent>> handlers) {
    this.clusterProperties = clusterProperties;
    this.auditHandler =
        handlers.getIfAvailable(() -> event -> log.info("Namespace audit: {}", event.toJson()));
  }

  @Around("@annotation(operation) && args(namespace,..,principal)")
  public Object audit(
      ProceedingJoinPoint point,
      AuditNamespaceOperation operation,
      String namespace,
      String principal)
      throws Throwable {
    Instant started = Instant.now();
    OperationStatus status = OperationStatus.FAILED;
    try {
      Object result = point.proceed();
      status = OperationStatus.SUCCESS;
      return result;
    } finally {
      try {
        auditHandler.audit(
            new NamespaceAuditEvent(
                started,
                clusterProperties.getClusterName(),
                namespace,
                principal,
                operation.value(),
                status));
      } catch (RuntimeException auditFailure) {
        log.error("Failed to record namespace audit event", auditFailure);
      }
    }
  }
}
