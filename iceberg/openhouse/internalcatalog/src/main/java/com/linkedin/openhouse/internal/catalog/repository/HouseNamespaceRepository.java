package com.linkedin.openhouse.internal.catalog.repository;

import com.linkedin.openhouse.common.exception.AlreadyExistsException;
import com.linkedin.openhouse.common.exception.EntityConcurrentModificationException;
import com.linkedin.openhouse.common.exception.checked.NotFoundException;
import com.linkedin.openhouse.internal.catalog.model.NamespaceMetadata;
import java.util.Map;

public interface HouseNamespaceRepository {
  NamespaceMetadata create(String namespaceName, Map<String, String> properties)
      throws AlreadyExistsException;

  NamespaceMetadata getByName(String namespaceName) throws NotFoundException;

  void delete(String namespaceName) throws EntityConcurrentModificationException, NotFoundException;

  NamespaceMetadata update(String namespaceName, NamespaceMetadata document)
      throws EntityConcurrentModificationException, NotFoundException;
}
