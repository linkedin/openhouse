package com.linkedin.openhouse.housetables.services;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.RequestValidationFailureException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.housetables.model.InvalidNamespaceDocumentException;
import com.linkedin.openhouse.housetables.model.NamespaceMetadata;
import java.util.Map;

public interface NamespacesService {
  NamespaceMetadata createNamespace(String namespaceName, Map<String, String> properties)
      throws AlreadyExistsException, RequestValidationFailureException;

  NamespaceMetadata getNamespace(String namespaceName) throws NotFoundException;

  /**
   * Deletes namespace metadata by name.
   *
   * @throws EntityConcurrentModificationException if a concurrent write changes the row after the
   *     delete transaction reads it
   */
  void deleteNamespace(String namespaceName) throws NotFoundException;

  /**
   * Replaces the property document at the supplied namespace UUID and revision.
   *
   * @throws InvalidNamespaceDocumentException if the replacement document does not match the stored
   *     namespace name or omits properties
   * @throws EntityConcurrentModificationException if the UUID or revision is stale, or a concurrent
   *     write wins before commit
   */
  NamespaceMetadata updateNamespace(String namespaceName, NamespaceMetadata document)
      throws NotFoundException, InvalidNamespaceDocumentException,
          RequestValidationFailureException;
}
