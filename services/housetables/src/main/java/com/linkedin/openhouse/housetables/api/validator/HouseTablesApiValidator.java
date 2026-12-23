package com.linkedin.openhouse.housetables.api.validator;

import com.linkedin.openhouse.common.exception.RequestValidationFailureException;

/** Interface defining validations for all /hts (housetables) REST endpoints. */
public interface HouseTablesApiValidator<K, V> {

  /**
   * Function to validate a request to get a row in a House Table given the key of the row.
   *
   * @param key The key object to identify the row to fetch.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validateGetEntity(K key) throws RequestValidationFailureException;

  /**
   * Function to validate a request to delete a row in a House Table given the key of the row.
   *
   * @param key The key object to identify the row to delete.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validateDeleteEntity(K key) throws RequestValidationFailureException;

  /**
   * Function to validate a request to get all rows that matches the given entity.
   *
   * @param entity The complete entity to be retrieved from House table.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validateGetEntities(V entity) throws RequestValidationFailureException;

  /**
   * Function to validate a request to get all rows that matches the given entity.
   *
   * @param entity The complete entity to be retrieved from House table.
   * @param page The page number for pagination.
   * @param size The size of the page for pagination.
   * @param sortBy The field to sort the results by.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validateGetEntities(V entity, int page, int size, String sortBy)
      throws RequestValidationFailureException;

  /**
   * Function to validate a request for upsert of a row in a House Table.
   *
   * @param entity The complete entity to be upsert-ed into target House table.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validatePutEntity(V entity) throws RequestValidationFailureException;

  /**
   * Function to validate a request to rename an existing row in a House Table to another Key ID.
   *
   * @param fromKey The key object to identify the row to rename.
   * @param toKey The key object to rename the row to.
   * @throws com.linkedin.openhouse.common.exception.RequestValidationFailureException if the
   *     request is invalid.
   */
  void validateRenameEntity(K fromKey, K toKey) throws RequestValidationFailureException;
}
