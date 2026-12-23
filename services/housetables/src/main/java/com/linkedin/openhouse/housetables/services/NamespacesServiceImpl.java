package com.linkedin.openhouse.housetables.services;

import com.linkedin.openhouse.cluster.configs.ClusterProperties;
import com.linkedin.openhouse.common.api.validator.NamespacePropertyLimits;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.housetables.config.db.DatabaseConfiguration.SupportedDbTypes;
import com.linkedin.openhouse.housetables.model.InvalidNamespaceDocumentException;
import com.linkedin.openhouse.housetables.model.NamespaceMetadata;
import com.linkedin.openhouse.housetables.model.NamespaceRow;
import com.linkedin.openhouse.housetables.repository.impl.jdbc.NamespaceHtsJdbcRepository;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import javax.persistence.EntityManager;
import javax.persistence.LockModeType;
import javax.persistence.OptimisticLockException;
import lombok.extern.slf4j.Slf4j;
import org.hibernate.StaleStateException;
import org.hibernate.exception.ConstraintViolationException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Service
@Slf4j
public class NamespacesServiceImpl implements NamespacesService {
  private final NamespaceHtsJdbcRepository repository;
  private final ClusterProperties clusterProperties;
  private final EntityManager entityManager;
  private final TransactionTemplate transactions;

  public NamespacesServiceImpl(
      NamespaceHtsJdbcRepository repository,
      ClusterProperties clusterProperties,
      EntityManager entityManager,
      PlatformTransactionManager transactionManager) {
    this.repository = repository;
    this.clusterProperties = clusterProperties;
    this.entityManager = entityManager;
    this.transactions = new TransactionTemplate(transactionManager);
    // Each operation owns transaction completion and failure handling.
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
  }

  @Override
  public NamespaceMetadata createNamespace(String namespaceName, Map<String, String> properties)
      throws AlreadyExistsException, RequestValidationFailureException {
    requireJdbcBackend();
    NamespacePropertyLimits.validate(properties);
    try {
      return transactions.execute(
          status -> {
            NamespaceRow namespace = new NamespaceRow(namespaceName, properties);
            entityManager.persist(namespace);
            repository.flush();
            return metadata(namespace, namespace.getVersion());
          });
    } catch (DataIntegrityViolationException exception) {
      boolean duplicateName =
          Optional.ofNullable(exception.getCause())
              .filter(ConstraintViolationException.class::isInstance)
              .map(ConstraintViolationException.class::cast)
              .map(ConstraintViolationException::getConstraintName)
              .map(name -> name.toLowerCase(Locale.ROOT).contains("uq_namespace_name"))
              .orElse(false);
      if (duplicateName) {
        throw new AlreadyExistsException("Namespace", namespaceName, exception);
      }
      throw exception;
    }
  }

  @Override
  public NamespaceMetadata getNamespace(String namespaceName) throws NotFoundException {
    requireJdbcBackend();
    return transactions
        .execute(
            status ->
                repository
                    .findByNamespaceName(namespaceName)
                    .map(namespace -> metadata(namespace, namespace.getVersion())))
        .orElseThrow(() -> new NotFoundException("Namespace not found: " + namespaceName));
  }

  @Override
  public void deleteNamespace(String namespaceName)
      throws EntityConcurrentModificationException, NotFoundException {
    requireJdbcBackend();
    boolean deleted;
    try {
      deleted =
          transactions.execute(
              status ->
                  repository
                      .findByNamespaceName(namespaceName)
                      .map(
                          namespace -> {
                            repository.delete(namespace);
                            repository.flush();
                            return true;
                          })
                      .orElse(false));
    } catch (RuntimeException exception) {
      if (isOptimisticLockFailure(exception)) {
        throw new EntityConcurrentModificationException(namespaceName, exception);
      }
      throw exception;
    }
    if (!deleted) {
      throw new NotFoundException("Namespace not found: " + namespaceName);
    }
  }

  @Override
  public NamespaceMetadata updateNamespace(
      String namespaceName, NamespaceMetadata namespaceMetadata)
      throws EntityConcurrentModificationException, NotFoundException,
          RequestValidationFailureException {
    requireJdbcBackend();
    UpdateOutcome outcome;
    try {
      outcome =
          transactions.execute(
              status -> {
                Optional<NamespaceRow> existing = repository.findByNamespaceName(namespaceName);
                if (!existing.isPresent()) {
                  return UpdateOutcome.notFound();
                }
                NamespaceRow namespace = existing.get();
                if (!namespace.getNamespaceUuid().equals(namespaceMetadata.getNamespaceUuid())
                    || !Long.toString(namespace.getVersion())
                        .equals(namespaceMetadata.getRevision())) {
                  status.setRollbackOnly();
                  return UpdateOutcome.conflict();
                }
                if (!namespace.getNamespaceName().equals(namespaceMetadata.getNamespaceName())
                    || namespaceMetadata.getProperties() == null) {
                  throw new InvalidNamespaceDocumentException();
                }
                try {
                  NamespacePropertyLimits.validate(namespaceMetadata.getProperties());
                } catch (RequestValidationFailureException validationFailure) {
                  status.setRollbackOnly();
                  return UpdateOutcome.validationFailure(validationFailure);
                }
                long version;
                if (namespace.getProperties().equals(namespaceMetadata.getProperties())) {
                  entityManager.lock(namespace, LockModeType.OPTIMISTIC_FORCE_INCREMENT);
                  version = namespace.getVersion() + 1;
                } else {
                  namespace.replaceProperties(namespaceMetadata.getProperties());
                  repository.flush();
                  version = namespace.getVersion();
                }
                return UpdateOutcome.updated(metadata(namespace, version));
              });
    } catch (RuntimeException exception) {
      if (isOptimisticLockFailure(exception)) {
        throw new EntityConcurrentModificationException(namespaceName, exception);
      }
      throw exception;
    }
    if (outcome.status == UpdateStatus.CONFLICT) {
      throw new EntityConcurrentModificationException(namespaceName, null);
    }
    if (outcome.status == UpdateStatus.VALIDATION_FAILURE) {
      throw outcome.validationFailure.orElseThrow(IllegalStateException::new);
    }
    NamespaceMetadata updated =
        outcome.metadata.orElseThrow(
            () -> new NotFoundException("Namespace not found: " + namespaceName));
    log.info(
        "Updated namespace {} (UUID {}) to revision {}",
        updated.getNamespaceName(),
        updated.getNamespaceUuid(),
        updated.getRevision());
    return updated;
  }

  private void requireJdbcBackend() {
    if (SupportedDbTypes.ICEBERG
        .name()
        .equals(clusterProperties.getClusterHouseTablesDatabaseType())) {
      throw new IllegalStateException("Namespace metadata requires a JDBC HouseTables backend.");
    }
  }

  private NamespaceMetadata metadata(NamespaceRow namespace, long version) {
    return NamespaceMetadata.builder()
        .namespaceUuid(namespace.getNamespaceUuid())
        .namespaceName(namespace.getNamespaceName())
        .properties(Collections.unmodifiableMap(new HashMap<>(namespace.getProperties())))
        .revision(Long.toString(version))
        .build();
  }

  private boolean isOptimisticLockFailure(RuntimeException exception) {
    for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
      if (cause instanceof OptimisticLockingFailureException
          || cause instanceof OptimisticLockException
          || cause instanceof StaleStateException) {
        return true;
      }
    }
    return false;
  }

  private enum UpdateStatus {
    UPDATED,
    NOT_FOUND,
    CONFLICT,
    VALIDATION_FAILURE
  }

  private static final class UpdateOutcome {
    private final UpdateStatus status;
    private final Optional<NamespaceMetadata> metadata;
    private final Optional<RequestValidationFailureException> validationFailure;

    private UpdateOutcome(
        UpdateStatus status,
        Optional<NamespaceMetadata> metadata,
        Optional<RequestValidationFailureException> validationFailure) {
      this.status = status;
      this.metadata = metadata;
      this.validationFailure = validationFailure;
    }

    private static UpdateOutcome updated(NamespaceMetadata metadata) {
      return new UpdateOutcome(UpdateStatus.UPDATED, Optional.of(metadata), Optional.empty());
    }

    private static UpdateOutcome notFound() {
      return new UpdateOutcome(UpdateStatus.NOT_FOUND, Optional.empty(), Optional.empty());
    }

    private static UpdateOutcome conflict() {
      return new UpdateOutcome(UpdateStatus.CONFLICT, Optional.empty(), Optional.empty());
    }

    private static UpdateOutcome validationFailure(
        RequestValidationFailureException validationFailure) {
      return new UpdateOutcome(
          UpdateStatus.VALIDATION_FAILURE, Optional.empty(), Optional.of(validationFailure));
    }
  }
}
