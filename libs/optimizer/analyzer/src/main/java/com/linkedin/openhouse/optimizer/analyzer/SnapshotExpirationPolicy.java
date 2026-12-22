package com.linkedin.openhouse.optimizer.analyzer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import lombok.NonNull;
import lombok.Value;

/**
 * The limits snapshot expiration applies to one table, read from its table properties.
 *
 * <p>The values match what the snapshot expiration job applies, so the assessment and the job agree
 * on what is removable. The age limit comes from the OpenHouse history policy ({@code
 * policies.history.maxAge} and {@code granularity}); without one, the job applies three days. The
 * version limit comes from {@code policies.history.versions}, when it is set. The branch and tag
 * age comes from {@code history.expire.max-ref-age-ms}; without it, Iceberg keeps every branch and
 * tag that sets no age of its own. The minimum snapshots kept on a branch comes from {@code
 * history.expire.min-snapshots-to-keep}, which Iceberg defaults to one.
 */
@Value
class SnapshotExpirationPolicy {
  /** Age limit the snapshot expiration job applies when the table has no history policy. */
  static final Duration DEFAULT_MAX_SNAPSHOT_AGE = Duration.ofDays(3);

  private static final String POLICIES_PROPERTY = "policies";
  private static final String MAX_REF_AGE_PROPERTY = "history.expire.max-ref-age-ms";
  private static final String MIN_SNAPSHOTS_TO_KEEP_PROPERTY =
      "history.expire.min-snapshots-to-keep";
  private static final int DEFAULT_MIN_SNAPSHOTS_TO_KEEP = 1;
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Snapshots older than this are removable unless a branch or tag keeps them. */
  @NonNull Duration maxSnapshotAge;

  /** Most snapshots to keep, when the history policy sets a version limit. */
  @NonNull Optional<Integer> maxVersions;

  /**
   * Branches and tags, other than {@code main}, whose snapshot is older than this are removable.
   * Empty when the table sets no limit, so only a branch or tag with its own limit is removed.
   */
  @NonNull Optional<Duration> maxRefAge;

  /** Newest snapshots of each branch that the age phase keeps, unless the branch sets its own. */
  int minSnapshotsToKeep;

  /** Reads the policy from a table's properties, applying the job's defaults for absent values. */
  static SnapshotExpirationPolicy fromTableProperties(Map<String, String> properties) {
    Optional<JsonNode> history =
        Optional.ofNullable(properties.get(POLICIES_PROPERTY))
            .flatMap(SnapshotExpirationPolicy::parse)
            .map(policies -> policies.path("history"))
            .filter(JsonNode::isObject);
    return new SnapshotExpirationPolicy(
        history.flatMap(SnapshotExpirationPolicy::maxSnapshotAge).orElse(DEFAULT_MAX_SNAPSHOT_AGE),
        history.flatMap(policy -> positiveInt(policy.path("versions"))),
        Optional.ofNullable(properties.get(MAX_REF_AGE_PROPERTY))
            .flatMap(SnapshotExpirationPolicy::positiveLong)
            .map(Duration::ofMillis),
        Optional.ofNullable(properties.get(MIN_SNAPSHOTS_TO_KEEP_PROPERTY))
            .flatMap(SnapshotExpirationPolicy::positiveLong)
            .map(Long::intValue)
            .orElse(DEFAULT_MIN_SNAPSHOTS_TO_KEEP));
  }

  /** The parsed JSON, or empty when the table's {@code policies} property is malformed. */
  private static Optional<JsonNode> parse(String json) {
    try {
      return Optional.ofNullable(MAPPER.readTree(json));
    } catch (JsonProcessingException malformed) {
      return Optional.empty();
    }
  }

  /**
   * The history policy's age limit. Like the job, a zero or missing age means the default, and the
   * granularity is converted with {@link ChronoUnit#getDuration()}.
   */
  private static Optional<Duration> maxSnapshotAge(JsonNode history) {
    Optional<ChronoUnit> granularity =
        Optional.of(history.path("granularity"))
            .filter(JsonNode::isValueNode)
            .map(JsonNode::asText)
            .flatMap(
                name ->
                    Arrays.stream(ChronoUnit.values())
                        .filter(unit -> unit.name().equalsIgnoreCase(name + "S"))
                        .findFirst());
    return positiveInt(history.path("maxAge"))
        .flatMap(maxAge -> granularity.map(unit -> unit.getDuration().multipliedBy(maxAge)));
  }

  private static Optional<Integer> positiveInt(JsonNode value) {
    return Optional.of(value)
        .filter(JsonNode::isValueNode)
        .map(JsonNode::asText)
        .flatMap(SnapshotExpirationPolicy::positiveLong)
        .map(Long::intValue);
  }

  private static Optional<Long> positiveLong(String value) {
    try {
      return Optional.of(Long.parseLong(value.trim())).filter(parsed -> parsed > 0);
    } catch (NumberFormatException notANumber) {
      return Optional.empty();
    }
  }
}
