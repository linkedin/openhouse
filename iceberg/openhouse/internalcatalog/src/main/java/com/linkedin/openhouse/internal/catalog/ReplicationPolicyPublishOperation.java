package com.linkedin.openhouse.internal.catalog;

import static com.linkedin.openhouse.internal.catalog.mapper.HouseTableSerdeUtils.getCanonicalFieldName;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/** Publishes changes to replication separately from opt-in maintenance stats. */
public final class ReplicationPolicyPublishOperation implements PostCommitOperation {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  public interface Publisher {
    void publish(CommitStats table, long revision, Map<String, String> destinations)
        throws Exception;
  }

  private final Publisher publisher;

  public ReplicationPolicyPublishOperation(Publisher publisher) {
    this.publisher = Objects.requireNonNull(publisher);
  }

  @Override
  public String getName() {
    return "replication-policy-publish";
  }

  @Override
  public void execute(PostCommitContext context) throws Exception {
    if (context.getCommittedMetadata() == null) {
      return;
    }
    String previous = context.getPreviousPolicies();
    String current =
        context.getCommittedMetadata().properties().get(getCanonicalFieldName("policies"));
    if (Objects.equals(previous, current)) {
      return;
    }
    Map<String, JsonNode> currentConfigs = configs(current);
    if (configs(previous).equals(currentConfigs)) {
      return;
    }
    Optional<CommitStats> event = CommitStatsPublishOperation.toCommitStats(context);
    if (event.isPresent()) {
      Map<String, String> destinations = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
      currentConfigs.forEach(
          (destination, config) ->
              destinations.put(destination, config.path("interval").asText("")));
      publisher.publish(event.get(), context.getRevision(), destinations);
    }
  }

  private static Map<String, JsonNode> configs(String policies) throws IOException {
    JsonNode configs =
        policies == null ? null : MAPPER.readTree(policies).at("/replication/config");
    Map<String, JsonNode> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    if (configs != null && !configs.isNull() && !configs.isMissingNode()) {
      if (!configs.isArray()) {
        throw new IllegalArgumentException("Expected replication.config array");
      }
      for (JsonNode config : configs) {
        result.put(config.required("destination").asText(), config);
      }
    }
    return result;
  }
}
