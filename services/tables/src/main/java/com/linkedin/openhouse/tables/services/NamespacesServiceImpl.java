package com.linkedin.openhouse.tables.services;

import com.linkedin.openhouse.common.api.validator.NamespacePropertyLimits;
import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.internal.catalog.model.NamespaceMetadata;
import com.linkedin.openhouse.internal.catalog.model.NamespacePropertyUpdate;
import com.linkedin.openhouse.internal.catalog.repository.HouseNamespaceRepository;
import com.linkedin.openhouse.tables.audit.AuditNamespaceOperation;
import com.linkedin.openhouse.tables.audit.model.OperationType;
import com.linkedin.openhouse.tables.authorization.Privileges;
import com.linkedin.openhouse.tables.exception.InvalidPropertyUpdateException;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

@Component
public class NamespacesServiceImpl implements NamespacesService {
  private final HouseNamespaceRepository namespaceRepository;
  private final AuthorizationUtils authorizationUtils;

  public NamespacesServiceImpl(
      HouseNamespaceRepository namespaceRepository, AuthorizationUtils authorizationUtils) {
    this.namespaceRepository = namespaceRepository;
    this.authorizationUtils = authorizationUtils;
  }

  @Override
  @AuditNamespaceOperation(OperationType.CREATE)
  public NamespaceMetadata createNamespace(
      String namespace, Map<String, String> properties, String principal)
      throws AlreadyExistsException, RequestValidationFailureException {
    authorizeNamespace(namespace, principal, Privileges.SYSTEM_ADMIN);
    NamespacePropertyLimits.validate(properties);
    return namespaceRepository.create(namespace, properties);
  }

  @Override
  @AuditNamespaceOperation(OperationType.READ)
  public NamespaceMetadata loadNamespaceMetadata(String namespace, String principal)
      throws NotFoundException {
    authorizeNamespace(namespace, principal, Privileges.GET_TABLE_METADATA);
    return namespaceRepository.getByName(namespace);
  }

  @Override
  @AuditNamespaceOperation(OperationType.UPDATE)
  public NamespacePropertyUpdate updateNamespaceProperties(
      String namespace, Map<String, String> updates, Set<String> removals, String principal)
      throws EntityConcurrentModificationException, NotFoundException,
          InvalidPropertyUpdateException, RequestValidationFailureException {
    authorizeNamespace(namespace, principal, Privileges.SYSTEM_ADMIN);
    if (!Collections.disjoint(updates.keySet(), removals)) {
      throw new InvalidPropertyUpdateException("Updates and removals must use disjoint keys");
    }
    NamespaceMetadata current = namespaceRepository.getByName(namespace);
    List<String> removed =
        removals.stream()
            .filter(current.getProperties()::containsKey)
            .sorted()
            .collect(Collectors.toList());
    List<String> missing =
        removals.stream()
            .filter(key -> !current.getProperties().containsKey(key))
            .sorted()
            .collect(Collectors.toList());
    Map<String, String> properties = new HashMap<>(current.getProperties());
    properties.keySet().removeAll(removals);
    properties.putAll(updates);
    NamespacePropertyLimits.validate(properties);
    namespaceRepository.update(
        namespace,
        new NamespaceMetadata(
            current.getNamespaceUuid(),
            current.getNamespaceName(),
            properties,
            current.getRevision()));
    return new NamespacePropertyUpdate(
        updates.keySet().stream().sorted().collect(Collectors.toList()), removed, missing);
  }

  @Override
  @AuditNamespaceOperation(OperationType.DELETE)
  public void dropNamespace(String namespace, String principal)
      throws EntityConcurrentModificationException, NotFoundException {
    authorizeNamespace(namespace, principal, Privileges.SYSTEM_ADMIN);
    namespaceRepository.delete(namespace);
  }

  private void authorizeNamespace(String namespace, String principal, Privileges privilege) {
    authorizationUtils.checkDatabasePrivilege(
        namespace.toLowerCase(Locale.ROOT), principal, privilege);
  }
}
