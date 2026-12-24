package com.linkedin.openhouse.internal.catalog.view;

/** A replacement's caller-supplied source dialect differs from the valid stored source dialect. */
public class ViewSourceDialectMismatchException extends Exception {

  public ViewSourceDialectMismatchException(String databaseId, String viewId) {
    super(
        String.format(
            "Cannot replace view %s.%s: sourceDialect must match the current view",
            databaseId, viewId));
  }
}
