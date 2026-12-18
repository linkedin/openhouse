package com.linkedin.openhouse.tables.audit.model;

import com.linkedin.openhouse.common.audit.model.BaseAuditEvent;
import java.time.Instant;
import lombok.EqualsAndHashCode;
import lombok.Value;

@Value
@EqualsAndHashCode(callSuper = false)
public class NamespaceAuditEvent extends BaseAuditEvent {
  Instant eventTimestamp;
  String clusterName;
  String namespace;
  String user;
  OperationType operationType;
  OperationStatus operationStatus;
}
