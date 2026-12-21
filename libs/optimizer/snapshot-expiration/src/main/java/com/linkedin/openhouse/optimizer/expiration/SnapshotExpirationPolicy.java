package com.linkedin.openhouse.optimizer.expiration;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import lombok.Value;

/**
 * The expiration limits snapshot expiration applies to one table, read from its table properties.
 *
 * <p>The values match what the snapshot expiration job applies, so the assessment and the job agree
 * on what is removable:
 *
 * <ul>
 *   <li>The age limit comes from the OpenHouse history policy ({@code policies.history.maxAge} and
 *       {@code granularity}). Without one, the job applies three days.
 *   <li>The version limit comes from {@code policies.history.versions}; zero means no limit.
 *   <li>The branch and tag age comes from {@code history.expire.max-ref-age-ms}. OpenHouse stamps
 *       seven days on every commit; a table that has not committed since lacks the stamp and is
 *       treated as having it.
 *   <li>The minimum snapshots kept on a branch comes from {@code
 *       history.expire.min-snapshots-to-keep}, which Iceberg defaults to one.
 * </ul>
 */
@Value
public class SnapshotExpirationPolicy {
  /** Age limit the snapshot expiration job applies when the table has no history policy. */
  public static final Duration DEFAULT_MAX_SNAPSHOT_AGE = Duration.ofDays(3);

  /** Branch and tag age limit OpenHouse stamps on every commit. */
  public static final Duration DEFAULT_MAX_REF_AGE = Duration.ofDays(7);

  static final String POLICIES_PROPERTY = "policies";
  static final String MAX_REF_AGE_PROPERTY = "history.expire.max-ref-age-ms";
  static final String MIN_SNAPSHOTS_TO_KEEP_PROPERTY = "history.expire.min-snapshots-to-keep";
  private static final int DEFAULT_MIN_SNAPSHOTS_TO_KEEP = 1;

  /** Snapshots older than this are removable unless a branch or tag keeps them. */
  Duration maxSnapshotAge;

  /** Most snapshots to keep; zero means no version limit. */
  int maxVersions;

  /**
   * Branches and tags, other than {@code main}, whose snapshot is older than this are removable.
   */
  Duration maxRefAge;

  /** Newest snapshots of each branch that are always kept. */
  int minSnapshotsToKeep;

  /** Reads the policy from a table's properties, applying the job's defaults for absent values. */
  public static SnapshotExpirationPolicy fromTableProperties(Map<String, String> properties) {
    Optional<JsonObject> history = historyPolicy(properties.get(POLICIES_PROPERTY));
    return new SnapshotExpirationPolicy(
        history.flatMap(SnapshotExpirationPolicy::maxSnapshotAge).orElse(DEFAULT_MAX_SNAPSHOT_AGE),
        history.flatMap(policy -> positiveInt(policy.get("versions"))).orElse(0),
        positiveLong(properties.get(MAX_REF_AGE_PROPERTY))
            .map(Duration::ofMillis)
            .orElse(DEFAULT_MAX_REF_AGE),
        positiveLong(properties.get(MIN_SNAPSHOTS_TO_KEEP_PROPERTY))
            .map(Long::intValue)
            .orElse(DEFAULT_MIN_SNAPSHOTS_TO_KEEP));
  }

  private static Optional<JsonObject> historyPolicy(String policiesJson) {
    if (policiesJson == null) {
      return Optional.empty();
    }
    try {
      JsonElement policies = JsonParser.parseString(policiesJson);
      return policies.isJsonObject() && policies.getAsJsonObject().has("history")
          ? Optional.of(policies.getAsJsonObject().get("history"))
              .filter(JsonElement::isJsonObject)
              .map(JsonElement::getAsJsonObject)
          : Optional.empty();
    } catch (JsonParseException malformed) {
      return Optional.empty();
    }
  }

  /**
   * The history policy's age limit. Like the job, a zero or missing age means the default, and the
   * granularity is converted with {@link ChronoUnit#getDuration()}.
   */
  private static Optional<Duration> maxSnapshotAge(JsonObject history) {
    Optional<String> granularity =
        Optional.ofNullable(history.get("granularity"))
            .filter(JsonElement::isJsonPrimitive)
            .map(JsonElement::getAsString);
    return positiveInt(history.get("maxAge"))
        .flatMap(
            maxAge ->
                granularity
                    .flatMap(SnapshotExpirationPolicy::chronoUnit)
                    .map(unit -> unit.getDuration().multipliedBy(maxAge)));
  }

  private static Optional<ChronoUnit> chronoUnit(String granularity) {
    try {
      return Optional.of(ChronoUnit.valueOf(granularity.toUpperCase(Locale.ROOT) + "S"));
    } catch (IllegalArgumentException unknownGranularity) {
      return Optional.empty();
    }
  }

  private static Optional<Integer> positiveInt(JsonElement value) {
    return Optional.ofNullable(value)
        .filter(JsonElement::isJsonPrimitive)
        .map(JsonElement::getAsString)
        .flatMap(SnapshotExpirationPolicy::positiveLong)
        .map(Long::intValue);
  }

  private static Optional<Long> positiveLong(String value) {
    if (value == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(Long.parseLong(value.trim())).filter(parsed -> parsed > 0);
    } catch (NumberFormatException notANumber) {
      return Optional.empty();
    }
  }
}
