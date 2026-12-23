package com.linkedin.openhouse.tables.services;

import com.linkedin.openhouse.tables.api.spec.v0.request.CreateUpdateViewRequestBody;
import com.linkedin.openhouse.tables.exception.ViewApiException;
import com.linkedin.openhouse.tables.exception.ViewErrorCode;
import com.linkedin.openhouse.tables.model.ViewDto;
import com.linkedin.openhouse.tables.model.ViewListResult;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Component;

/**
 * Disabled {@link ViewsService} implementation. Every operation reports {@link
 * ViewErrorCode#VIEWS_DISABLED}, producing HTTP 404 without reading or writing view state.
 *
 * <p>Registered only when the Iceberg view API is absent from the runtime ({@link ViewsServiceImpl}
 * is registered otherwise), so exactly one {@code ViewsService} bean exists per runtime and both
 * emit the identical 404 shape whether views are runtime-absent or per-database-disabled.
 */
@Component
@ConditionalOnMissingClass("org.apache.iceberg.view.ViewMetadata")
public class ViewsDisabledService implements ViewsService {

  /**
   * Fixed and redacted. The message is copied into the error body and into service audit events, so
   * it must never echo request content.
   */
  static final String VIEWS_DISABLED_MESSAGE = "Views are disabled";

  @Override
  public ViewDto getView(String databaseId, String viewId, String actingPrincipal)
      throws ViewApiException {
    throw viewsDisabled();
  }

  @Override
  public ViewListResult getAllViews(
      String databaseId, String pageToken, int size, String sortBy, String actingPrincipal)
      throws ViewApiException {
    throw viewsDisabled();
  }

  @Override
  public Pair<ViewDto, Boolean> putView(
      CreateUpdateViewRequestBody requestBody, String actingPrincipal, boolean failOnExist)
      throws ViewApiException {
    throw viewsDisabled();
  }

  @Override
  public void deleteView(String databaseId, String viewId, String actingPrincipal)
      throws ViewApiException {
    throw viewsDisabled();
  }

  private ViewApiException viewsDisabled() {
    return new ViewApiException(ViewErrorCode.VIEWS_DISABLED, VIEWS_DISABLED_MESSAGE);
  }
}
