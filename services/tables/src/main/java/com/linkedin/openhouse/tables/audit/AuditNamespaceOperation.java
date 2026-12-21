package com.linkedin.openhouse.tables.audit;

import com.linkedin.openhouse.tables.audit.model.OperationType;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface AuditNamespaceOperation {
  OperationType value();
}
