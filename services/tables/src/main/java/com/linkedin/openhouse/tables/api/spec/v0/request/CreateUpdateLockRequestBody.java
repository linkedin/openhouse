package com.linkedin.openhouse.tables.api.spec.v0.request;

import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.gson.GsonBuilder;
import com.linkedin.openhouse.tables.api.spec.v0.request.components.LockReason;
import io.swagger.v3.oas.annotations.media.Schema;
import javax.validation.constraints.NotEmpty;
import javax.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Builder
@EqualsAndHashCode
@Getter
@AllArgsConstructor(access = AccessLevel.PROTECTED)
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class CreateUpdateLockRequestBody {
  @Schema(description = "locked state to be created/updated for table.")
  @NotEmpty(message = "locked cannot be empty")
  @NotNull(message = "locked value cannot be null")
  boolean locked;

  @Schema(description = "reason for creating/updating the lock on table")
  String message;

  @Schema(
      description =
          "Omitted or null reasons are interpreted as LEGACY when locked=true; otherwise they "
              + "remain null. Explicit reasons are preserved.",
      nullable = true)
  LockReason reason;

  @Schema(
      description = "lock creation epoch time measured in UTC milliseconds for a table",
      example = "1651002318265")
  @Builder.Default
  long creationTime = System.currentTimeMillis();

  @Schema(
      description = "lock expiration time for a table is `n` days from creationTime",
      example = "3")
  int expirationInDays = 0;

  @Schema(
      description =
          "If supplied, the table must have this UUID. A recreated table can reuse a UUID; "
              + "send expectedCreationTime as well to check both.",
      nullable = true)
  private String expectedTableUUID;

  @Schema(
      description =
          "If supplied, the table must have this creation time in UTC epoch milliseconds.",
      minimum = "1",
      nullable = true)
  private Long expectedCreationTime;

  // Jackson otherwise coerces an empty string to null (unguarded) and truncates fractional times.
  @JsonSetter("expectedCreationTime")
  private void setExpectedCreationTime(JsonNode value) {
    if (value != null
        && !value.isNull()
        && (!value.isIntegralNumber() || !value.canConvertToLong())) {
      throw new IllegalArgumentException("expectedCreationTime must be an integer in milliseconds");
    }
    expectedCreationTime = value == null || value.isNull() ? null : value.longValue();
  }

  public LockReason getReason() {
    return reason == null && locked ? LockReason.LEGACY : reason;
  }

  public String toJson() {
    return new GsonBuilder().serializeNulls().create().toJson(this);
  }
}
