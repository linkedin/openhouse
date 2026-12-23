package com.linkedin.openhouse.housetables.api.handler;

import com.linkedin.openhouse.common.api.spec.ApiResponse;
import com.linkedin.openhouse.housetables.api.spec.model.TableToggleStatusKey;
import com.linkedin.openhouse.housetables.api.spec.model.ToggleStatus;

public interface ToggleStatusesApiHandler
    extends HouseTablesApiHandler<TableToggleStatusKey, ToggleStatus> {

  @Override
  ApiResponse<Void> deleteEntity(TableToggleStatusKey key);
}
