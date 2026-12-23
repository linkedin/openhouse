package com.linkedin.openhouse.tables.services;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.internal.catalog.model.NamespaceMetadata;
import com.linkedin.openhouse.internal.catalog.model.NamespacePropertyUpdate;
import com.linkedin.openhouse.tables.exception.InvalidPropertyUpdateException;
import java.util.Map;
import java.util.Set;

public interface NamespacesService {
  NamespaceMetadata createNamespace(
      String namespace, Map<String, String> properties, String principal)
      throws AlreadyExistsException, RequestValidationFailureException;

  NamespaceMetadata loadNamespaceMetadata(String namespace, String principal)
      throws NotFoundException;

  /**
   * Applies the requested updates and removals, preserving unspecified properties.
   *
   * @throws EntityConcurrentModificationException if the namespace changes between reading its
   *     metadata and committing the update
   */
  NamespacePropertyUpdate updateNamespaceProperties(
      String namespace, Map<String, String> updates, Set<String> removals, String principal)
      throws EntityConcurrentModificationException, NotFoundException,
          InvalidPropertyUpdateException, RequestValidationFailureException;

  /**
   * Deletes namespace metadata by name without deleting tables.
   *
   * @throws EntityConcurrentModificationException if HouseTables detects a concurrent write during
   *     deletion
   */
  void dropNamespace(String namespace, String principal)
      throws EntityConcurrentModificationException, NotFoundException;
}
