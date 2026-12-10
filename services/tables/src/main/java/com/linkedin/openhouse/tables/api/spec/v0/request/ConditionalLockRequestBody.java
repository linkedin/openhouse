package com.linkedin.openhouse.tables.api.spec.v0.request;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AccessLevel;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@Getter
@SuperBuilder
@EqualsAndHashCode(callSuper = true)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ConditionalLockRequestBody extends CreateUpdateLockRequestBody {
  @Schema(description = "Observed table UUID.", required = true)
  private String expectedTableUUID;

  @Schema(description = "Observed table creation time in UTC milliseconds.", required = true)
  private Long expectedCreationTime;
}
