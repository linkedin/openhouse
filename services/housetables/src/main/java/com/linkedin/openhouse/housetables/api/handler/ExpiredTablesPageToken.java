package com.linkedin.openhouse.housetables.api.handler;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.linkedin.openhouse.housetables.services.model.ExpiredTableCursor;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Optional;

/**
 * Converts the cursor of the expired list to and from the page token of the API. The token is
 * opaque to clients, so the cursor can change without an API change.
 */
final class ExpiredTablesPageToken {

  private ExpiredTablesPageToken() {}

  static String encode(ExpiredTableCursor cursor) {
    JsonObject json = new JsonObject();
    json.addProperty("expiredAsOfMs", cursor.getExpiredAsOfMs());
    json.addProperty("purgeAfterMs", cursor.getPurgeAfterMs());
    json.addProperty("databaseId", cursor.getDatabaseId());
    json.addProperty("tableId", cursor.getTableId());
    json.addProperty("deletedAtMs", cursor.getDeletedAtMs());
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(json.toString().getBytes(StandardCharsets.UTF_8));
  }

  /** @return the cursor, or empty if the token is not one that {@link #encode} made */
  static Optional<ExpiredTableCursor> decode(String token) {
    try {
      JsonObject json =
          JsonParser.parseString(
                  new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8))
              .getAsJsonObject();
      return Optional.of(
          ExpiredTableCursor.builder()
              .expiredAsOfMs(json.get("expiredAsOfMs").getAsLong())
              .purgeAfterMs(json.get("purgeAfterMs").getAsLong())
              .databaseId(json.get("databaseId").getAsString())
              .tableId(json.get("tableId").getAsString())
              .deletedAtMs(json.get("deletedAtMs").getAsLong())
              .build());
    } catch (RuntimeException e) {
      // Base64, JSON, a missing field, or a wrong type: each is a malformed token.
      return Optional.empty();
    }
  }
}
