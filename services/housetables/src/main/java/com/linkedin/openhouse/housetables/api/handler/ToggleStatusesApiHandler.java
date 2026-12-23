package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.housetables.api.spec.model.TableToggleStatusKey;
import com.linkedin.openhouse.housetables.api.spec.model.ToggleStatus;
import com.linkedin.openhouse.housetables.api.spec.response.EntityResponseBody;

public interface ToggleStatusesApiHandler
    extends HouseTablesApiHandler<TableToggleStatusKey, ToggleStatus> {

  @Override
  ApiResponse<EntityResponseBody<ToggleStatus>> getEntity(TableToggleStatusKey key);

  @Override
  ApiResponse<Void> deleteEntity(TableToggleStatusKey key);

  @Override
  ApiResponse<EntityResponseBody<ToggleStatus>> putEntity(ToggleStatus entity);

  @Override
  ApiResponse<Void> renameEntity(ToggleStatus fromEntity, ToggleStatus toEntity);
}
