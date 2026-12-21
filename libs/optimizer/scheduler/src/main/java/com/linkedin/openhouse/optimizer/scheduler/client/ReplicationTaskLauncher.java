package com.linkedin.openhouse.optimizer.scheduler.client;

import com.linkedin.openhouse.optimizer.model.TableOperationDto;

/** Submits one replica setup. Implementations use the operation identity for idempotent retries. */
@FunctionalInterface
public interface ReplicationTaskLauncher {
  String submit(TableOperationDto operation);
}
