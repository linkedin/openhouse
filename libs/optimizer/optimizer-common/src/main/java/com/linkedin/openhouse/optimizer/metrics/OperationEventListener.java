package com.linkedin.openhouse.optimizer.metrics;

import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
@RequiredArgsConstructor
class OperationEventListener {
  private final OperationEventPublisher publisher;

  // Without an outer transaction, the analyzer's conditional update has already committed.
  @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
  void onCommitted(OperationEventDto event) {
    publisher.publish(event);
  }
}
