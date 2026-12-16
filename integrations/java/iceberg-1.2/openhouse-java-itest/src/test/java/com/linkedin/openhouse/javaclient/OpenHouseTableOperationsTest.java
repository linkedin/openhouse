package com.linkedin.openhouse.javaclient;

import static org.mockito.Mockito.*;

import com.linkedin.openhouse.gen.tables.client.api.SnapshotApi;
import com.linkedin.openhouse.gen.tables.client.api.TableApi;
import com.linkedin.openhouse.gen.tables.client.invoker.ApiClient;
import com.linkedin.openhouse.gen.tables.client.model.CreateUpdateTableRequestBody;
import com.linkedin.openhouse.gen.tables.client.model.GetTableResponseBody;
import com.linkedin.openhouse.gen.tables.client.model.History;
import com.linkedin.openhouse.gen.tables.client.model.IcebergSnapshotsRequestBody;
import com.linkedin.openhouse.gen.tables.client.model.LockState;
import com.linkedin.openhouse.gen.tables.client.model.Policies;
import com.linkedin.openhouse.gen.tables.client.model.PolicyTag;
import com.linkedin.openhouse.gen.tables.client.model.Retention;
import com.linkedin.openhouse.javaclient.exception.WebClientWithMessageException;
import com.linkedin.openhouse.javaclient.precommit.PreCommitHook;
import com.linkedin.openhouse.javaclient.precommit.PreCommitHookContext;
import com.linkedin.openhouse.javaclient.precommit.PreCommitHookOperation;
import com.linkedin.openhouse.javaclient.precommit.PreCommitHookRejectedException;
import com.linkedin.openhouse.relocated.com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.openhouse.relocated.com.fasterxml.jackson.databind.node.ArrayNode;
import com.linkedin.openhouse.relocated.com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.openhouse.relocated.org.springframework.http.HttpStatus;
import com.linkedin.openhouse.relocated.org.springframework.web.reactive.function.client.WebClientRequestException;
import com.linkedin.openhouse.relocated.org.springframework.web.reactive.function.client.WebClientResponseException;
import com.linkedin.openhouse.relocated.reactor.core.publisher.Mono;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.commons.compress.utils.Lists;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.Tasks;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

public class OpenHouseTableOperationsTest {

  /**
   * A minimal overwrite for {@link OpenHouseTableOperations} to avoid complicated mocking for the
   * constructMetadataRequestBody method.
   *
   * <p>Please refrain from enlarging the overwrite scope.
   */
  private class OpenHouseTableOperationsForTest extends OpenHouseTableOperations {
    OpenHouseTableOperationsForTest(
        TableIdentifier tableIdentifier,
        FileIO fileIO,
        TableApi tableApi,
        SnapshotApi snapshotApi,
        String cluster) {
      super(tableIdentifier, fileIO, tableApi, snapshotApi, cluster);
    }

    @Override
    protected CreateUpdateTableRequestBody constructMetadataRequestBody(
        TableMetadata base, TableMetadata metadata) {
      CreateUpdateTableRequestBody dummyBody = new CreateUpdateTableRequestBody();
      dummyBody.setDatabaseId("db");
      dummyBody.setTableId("tbl");
      return dummyBody;
    }
  }

  @Test
  public void testCreateUpdateTableErrorHandle() {
    TableIdentifier id = TableIdentifier.of("a", "b");
    FileIO mockFileIO = mock(FileIO.class);
    TableApi mockTableApi = mock(TableApi.class);
    SnapshotApi mockSnapshotApi = mock(SnapshotApi.class);
    OpenHouseTableOperationsForTest openHouseTableOperations =
        new OpenHouseTableOperationsForTest(
            id, mockFileIO, mockTableApi, mockSnapshotApi, "cluster");

    TableMetadata metadata = mock(TableMetadata.class);
    TableMetadata base = mock(TableMetadata.class);

    // ensure the metadata-comparison triggers
    Schema mockSchemaX = mock(Schema.class);
    Schema mockSchemaY = mock(Schema.class);
    when(metadata.schema()).thenReturn(mockSchemaX);
    when(base.schema()).thenReturn(mockSchemaY);
    Map<String, String> propsBase = ImmutableMap.of();
    Map<String, String> propsMeta = ImmutableMap.of("a", "b");
    when(metadata.properties()).thenReturn(propsMeta);
    when(base.properties()).thenReturn(propsBase);

    // ensure this is not a snapshot change
    List<Snapshot> snapshotList = Lists.newArrayList();
    when(metadata.snapshots()).thenReturn(snapshotList);
    when(base.snapshots()).thenReturn(snapshotList);

    // Ensure tableApi throw expected exception

    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientResponseException.ServiceUnavailable.class)));
    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientResponseException.GatewayTimeout.class)));
    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientResponseException.NotFound.class)));
    Assertions.assertThrows(
        NoSuchTableException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientResponseException.InternalServerError.class)));
    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientResponseException.NotImplemented.class)));
    Assertions.assertThrows(
        WebClientWithMessageException.class,
        () -> openHouseTableOperations.doCommit(base, metadata));
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(mock(WebClientRequestException.class)));
    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    WebClientResponseException exception40x =
        mock(WebClientResponseException.MethodNotAllowed.class);
    when(exception40x.getStatusCode()).thenReturn(HttpStatus.METHOD_NOT_ALLOWED);
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(exception40x));
    Assertions.assertThrows(
        WebClientWithMessageException.class,
        () -> openHouseTableOperations.doCommit(base, metadata));
    WebClientResponseException exception50x = mock(WebClientResponseException.BadGateway.class);
    when(exception50x.getStatusCode()).thenReturn(HttpStatus.BAD_GATEWAY);
    when(mockTableApi.updateTableV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(exception50x));
    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
  }

  @Test
  public void testCreateUpdateTableInterruptedErrorHandle() throws InterruptedException {
    TableIdentifier id = TableIdentifier.of("a", "b");
    FileIO mockFileIO = mock(FileIO.class);
    TableApi mockTableApi = mock(TableApi.class);
    SnapshotApi mockSnapshotApi = mock(SnapshotApi.class);
    OpenHouseTableOperationsForTest openHouseTableOperations =
        new OpenHouseTableOperationsForTest(
            id, mockFileIO, mockTableApi, mockSnapshotApi, "cluster");

    TableMetadata metadata = mock(TableMetadata.class);
    TableMetadata base = mock(TableMetadata.class);

    // ensure the metadata-comparison triggers
    Schema mockSchemaX = mock(Schema.class);
    Schema mockSchemaY = mock(Schema.class);
    when(metadata.schema()).thenReturn(mockSchemaX);
    when(base.schema()).thenReturn(mockSchemaY);
    Map<String, String> propsBase = ImmutableMap.of();
    Map<String, String> propsMeta = ImmutableMap.of("a", "b");
    when(metadata.properties()).thenReturn(propsMeta);
    when(base.properties()).thenReturn(propsBase);

    // ensure this is a snapshot change
    List<Snapshot> snapshotList = Lists.newArrayList();
    List<Snapshot> snapshotList1 = Lists.newArrayList();
    when(metadata.snapshots()).thenReturn(snapshotList);
    when(base.snapshots()).thenReturn(snapshotList1);

    // Simulates a long-running operation
    when(mockTableApi.updateTableV1(anyString(), anyString(), any())).thenReturn(Mono.never());

    // Interrupt the current thread before calling .block()
    // When .block() is called on response mono from snapshotApi, it detects that the thread is
    // interrupted
    // and throws a RuntimeException wrapping an InterruptedException
    Thread.currentThread().interrupt();

    Assertions.assertThrows(
        CommitStateUnknownException.class, () -> openHouseTableOperations.doCommit(base, metadata));
    // ensure that the thread interrupt is cleared for other tests
    Assertions.assertFalse(Thread.interrupted());
  }

  @Test
  public void testNoPoliciesInMetadata() {
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(Collections.emptyMap());
    Policies updatedPolicies = mock(OpenHouseTableOperations.class).buildUpdatedPolicies(metadata);
    Assertions.assertNull(updatedPolicies);
  }

  @Test
  public void testPoliciesInMetadataNoUpdate() {
    Map<String, String> props = new HashMap<>();
    props.put("policies", "{\"retention\": {\"count\": \"1\", \"granularity\": \"DAY\"}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(1, updatedPolicies.getRetention().getCount());
    Assertions.assertEquals(
        Retention.GranularityEnum.DAY, updatedPolicies.getRetention().getGranularity());
  }

  @Test
  public void testActiveSystemOnlyLockPoliciesAreReadable() {
    Policies policies =
        buildUpdatedPolicies(
            "{\"retention\": {\"count\": \"1\", \"granularity\": \"DAY\"}, "
                + "\"lockState\": {\"locked\": true, \"reason\": \"SYSTEM_ONLY\"}}");
    Assertions.assertEquals(1, policies.getRetention().getCount());
    Assertions.assertTrue(policies.getLockState().getLocked());
    Assertions.assertEquals(LockState.ReasonEnum.SYSTEM_ONLY, policies.getLockState().getReason());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"lockState\": {\"locked\": true, \"reason\": \"LEGACY\"}}",
        "{\"lockState\": {\"locked\": false, \"reason\": \"SYSTEM_ONLY\"}}",
        "{\"lockState\": {\"locked\": true, \"reason\": \"SYSTEM_ONLY\""
      })
  public void testOtherOrMalformedLockPoliciesKeepTheExistingParseFailure(String policiesString) {
    RuntimeException failure =
        Assertions.assertThrows(RuntimeException.class, () -> buildUpdatedPolicies(policiesString));
    Assertions.assertEquals(
        "OpenHouse: Cannot convert policies string to policies object", failure.getMessage());
  }

  private static Policies buildUpdatedPolicies(String policiesString) {
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(Collections.singletonMap("policies", policiesString));
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    return openHouseTableOperations.buildUpdatedPolicies(metadata);
  }

  @Test
  public void testNoPoliciesButUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put("updated.openhouse.policy", "{\"sharingEnabled\": true}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertTrue(updatedPolicies.getSharingEnabled().booleanValue());
  }

  @Test
  public void testPoliciesExistUpdateExist() {
    Map<String, String> props = new HashMap<>();
    props.put("policies", "{\"retention\": {\"count\": \"1\", \"granularity\": \"DAY\"}}");
    props.put("updated.openhouse.policy", "{\"sharingEnabled\": true}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertTrue(updatedPolicies.getSharingEnabled().booleanValue());
    Assertions.assertEquals(1, updatedPolicies.getRetention().getCount());
    Assertions.assertEquals(
        Retention.GranularityEnum.DAY, updatedPolicies.getRetention().getGranularity());
  }

  @Test
  public void testPoliciesSharingAndRetentionUpdate() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "policies",
        "{\"retention\": {\"count\": \"1\", \"granularity\": \"DAY\"}, \"sharingEnabled\": true}");
    props.put(
        "updated.openhouse.policy",
        "{\"retention\": {\"count\": \"5\", \"granularity\": \"HOUR\"}, \"sharingEnabled\": false}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertFalse(updatedPolicies.getSharingEnabled().booleanValue());
    Assertions.assertEquals(5, updatedPolicies.getRetention().getCount());
    Assertions.assertEquals(
        Retention.GranularityEnum.HOUR, updatedPolicies.getRetention().getGranularity());
  }

  @Test
  public void testNoColumnPolicyTagsButUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "updated.openhouse.policy", "{ \"columnTags\": " + "{ \"col1\": {\"tags\": [\"PII\"]}} }");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Set<PolicyTag.TagsEnum> tags =
        new HashSet<PolicyTag.TagsEnum>(Arrays.asList(PolicyTag.TagsEnum.PII));
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertTrue(updatedPolicies.getColumnTags().containsKey("col1"));
    Assertions.assertEquals(tags, updatedPolicies.getColumnTags().get("col1").getTags());
  }

  @Test
  public void testColumnPolicyTagsExistUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put("policies", "{ \"columnTags\": " + "{ \"col1\": {\"tags\": [\"PII\"]}} }");
    props.put(
        "updated.openhouse.policy", "{ \"columnTags\": " + "{ \"col2\": {\"tags\": [\"HC\"]}} }");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Set<PolicyTag.TagsEnum> tagPII =
        new HashSet<PolicyTag.TagsEnum>(Arrays.asList(PolicyTag.TagsEnum.PII));
    Set<PolicyTag.TagsEnum> tagHC =
        new HashSet<PolicyTag.TagsEnum>(Arrays.asList(PolicyTag.TagsEnum.HC));
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertTrue(updatedPolicies.getColumnTags().containsKey("col1"));
    Assertions.assertEquals(tagPII, updatedPolicies.getColumnTags().get("col1").getTags());
    Assertions.assertTrue(updatedPolicies.getColumnTags().containsKey("col2"));
    Assertions.assertEquals(tagHC, updatedPolicies.getColumnTags().get("col2").getTags());
  }

  @Test
  public void testColumnPolicyTagsExistUpdateExistingPolicyTags() {
    Map<String, String> props = new HashMap<>();
    props.put("policies", "{ \"columnTags\": " + "{ \"col1\": {\"tags\": [\"PII\"]}} }");
    props.put(
        "updated.openhouse.policy", "{ \"columnTags\": " + "{ \"col1\": {\"tags\": [\"HC\"]}} }");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Set<PolicyTag.TagsEnum> tagHC =
        new HashSet<PolicyTag.TagsEnum>(Arrays.asList(PolicyTag.TagsEnum.HC));
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertTrue(updatedPolicies.getColumnTags().containsKey("col1"));
    Assertions.assertEquals(tagHC, updatedPolicies.getColumnTags().get("col1").getTags());
  }

  @Test
  public void testPoliciesReplicationExistsButNoUpdateEmptyInterval() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "policies", "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"\"}]}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getDestination(), "a");
    Assertions.assertTrue(
        updatedPolicies.getReplication().getConfig().get(0).getInterval().isEmpty());
    Assertions.assertEquals(updatedPolicies.getReplication().getConfig().size(), 1);
  }

  @Test
  public void testNoPoliciesReplicationButUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "updated.openhouse.policy",
        "{\"replication\":{\"config\":[{\"destination\":\"aa\", \"interval\":\"1D\"}]}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getDestination(), "aa");
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getInterval(), "1D");
    Assertions.assertEquals(updatedPolicies.getReplication().getConfig().size(), 1);
  }

  @Test
  public void testPoliciesReplicationExistsUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "policies",
        "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"1D\"}, {\"destination\":\"b\", \"interval\":\"1D\"}]}}");
    props.put(
        "updated.openhouse.policy",
        "{\"replication\":{\"config\":[{\"destination\":\"aa\", \"interval\":\"2D\"}]}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getDestination(), "aa");
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getInterval(), "2D");
    Assertions.assertEquals(updatedPolicies.getReplication().getConfig().size(), 1);
  }

  @Test
  public void testPoliciesReplicationExistsUpdateExistsForMultiple() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "policies",
        "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"1D\"}]}}");
    props.put(
        "updated.openhouse.policy",
        "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"1D\"}, {\"destination\":\"aa\", \"interval\":\"2D\"}]}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getDestination(), "a");
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(0).getInterval(), "1D");
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(1).getDestination(), "aa");
    Assertions.assertEquals(
        updatedPolicies.getReplication().getConfig().get(1).getInterval(), "2D");
    Assertions.assertEquals(updatedPolicies.getReplication().getConfig().size(), 2);
  }

  @Test
  public void testTableTypeForReplicationFlow() {
    Map<String, String> baseProps = new HashMap<>();
    Map<String, String> metaDataProps = new HashMap<>();
    baseProps.put("openhouse.tableType", "REPLICA_TABLE");
    baseProps.put("openhouse.clusterId", "cluster1");
    baseProps.put(
        "openhouse.policy",
        "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"1D\"}, {\"destination\":\"aa\", \"interval\":\"2D\"}]}}");

    TableMetadata base = mock(TableMetadata.class);
    metaDataProps.put("openhouse.tableType", "PRIMARY_TABLE");
    metaDataProps.put("openhouse.clusterId", "cluster2");
    metaDataProps.put(
        "openhouse.policy",
        "{\"replication\":{\"config\":[{\"destination\":\"a\", \"interval\":\"1D\"}, {\"destination\":\"aa\", \"interval\":\"2D\"}]}}");
    TableMetadata metadata = mock(TableMetadata.class);

    when(base.properties()).thenReturn(baseProps);
    Schema schema = new Schema();
    when(base.schema()).thenReturn(schema);

    when(metadata.properties()).thenReturn(metaDataProps);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);

    when(openHouseTableOperations.getTableType(base, metadata)).thenCallRealMethod();
    CreateUpdateTableRequestBody.TableTypeEnum tableType =
        openHouseTableOperations.getTableType(base, metadata);

    Assertions.assertEquals(tableType, CreateUpdateTableRequestBody.TableTypeEnum.REPLICA_TABLE);
  }

  @Test
  public void testPoliciesHistoryInMetadataNoUpdate() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "policies",
        "{\"history\": {\"maxAge\": \"1\", \"granularity\": \"DAY\", \"versions\": \"2\"}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(1, updatedPolicies.getHistory().getMaxAge());
    Assertions.assertEquals(
        History.GranularityEnum.DAY, updatedPolicies.getHistory().getGranularity());
    Assertions.assertEquals(2, updatedPolicies.getHistory().getVersions());
  }

  @Test
  public void testNoPoliciesHistoryExistsButUpdateExists() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "updated.openhouse.policy",
        "{\"history\": {\"maxAge\": \"1\", \"granularity\": \"DAY\", \"versions\": \"2\"}}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(1, updatedPolicies.getHistory().getMaxAge());
    Assertions.assertEquals(
        History.GranularityEnum.DAY, updatedPolicies.getHistory().getGranularity());
    Assertions.assertEquals(2, updatedPolicies.getHistory().getVersions());
  }

  @Test
  public void testPoliciesHistoryExistsUpdate() {
    Map<String, String> props = new HashMap<>();
    props.put(
        "openhouse.policy",
        "{\"history\": {\"maxAge\": \"2\", \"granularity\": \"HOUR\", \"versions\": \"3\"}}");
    props.put(
        "updated.openhouse.policy",
        "{\"history\": {\"maxAge\": \"1\", \"granularity\": \"DAY\", \"versions\": \"2\"}, \"sharingEnabled\": true}");
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(props);
    OpenHouseTableOperations openHouseTableOperations = mock(OpenHouseTableOperations.class);
    when(openHouseTableOperations.buildUpdatedPolicies(metadata)).thenCallRealMethod();
    Policies updatedPolicies = openHouseTableOperations.buildUpdatedPolicies(metadata);
    Assertions.assertNotNull(updatedPolicies);
    Assertions.assertEquals(1, updatedPolicies.getHistory().getMaxAge());
    Assertions.assertEquals(
        History.GranularityEnum.DAY, updatedPolicies.getHistory().getGranularity());
    Assertions.assertEquals(2, updatedPolicies.getHistory().getVersions());
    Assertions.assertEquals(true, updatedPolicies.getSharingEnabled());
  }

  private OpenHouseTableOperations refreshableOps(TableApi tableApi) {
    return refreshableOps(tableApi, mock(FileIO.class));
  }

  private OpenHouseTableOperations refreshableOps(TableApi tableApi, FileIO fileIO) {
    return OpenHouseTableOperations.builder()
        .tableIdentifier(TableIdentifier.of("db", "tbl"))
        .fileIO(fileIO)
        .tableApi(tableApi)
        .snapshotApi(mock(SnapshotApi.class))
        .cluster("cluster")
        .build();
  }

  /** No load yet → no config. */
  @Test
  public void testCurrentConfigNullBeforeRefresh() {
    Assertions.assertNull(refreshableOps(mock(TableApi.class)).currentConfig());
  }

  /** Config is captured when Iceberg actually reloads metadata, not merely on GET. */
  @Test
  public void testDoRefreshCapturesConfig() {
    String location = writeTempMetadata();
    Map<String, String> stamped =
        Collections.singletonMap("openhouse.read-bridge", "{\"read\":\"ON\"}");
    TableApi mockTableApi = mock(TableApi.class);
    GetTableResponseBody body = mock(GetTableResponseBody.class);
    when(body.getTableLocation()).thenReturn(location);
    when(body.getConfig()).thenReturn(stamped);
    when(mockTableApi.getTableV1(anyString(), anyString())).thenReturn(Mono.just(body));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();

    Assertions.assertSame(stamped, ops.currentConfig());
  }

  /** Absent config on a real load => null. */
  @Test
  public void testDoRefreshNullConfigWhenAbsent() {
    String location = writeTempMetadata();
    TableApi mockTableApi = mock(TableApi.class);
    GetTableResponseBody body = mock(GetTableResponseBody.class);
    when(body.getTableLocation()).thenReturn(location);
    when(body.getConfig()).thenReturn(null);
    when(mockTableApi.getTableV1(anyString(), anyString())).thenReturn(Mono.just(body));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();

    Assertions.assertNull(ops.currentConfig());
  }

  /**
   * Same metadata location: Iceberg skips reload, so a later GET that stops stamping must not clear
   * the config still paired with in-memory overlays.
   */
  @Test
  public void testDoRefreshKeepsConfigWhenLocationUnchanged() {
    String location = writeTempMetadata();
    Map<String, String> stamped =
        Collections.singletonMap("openhouse.read-bridge", "{\"read\":\"ON\"}");

    GetTableResponseBody withConfig = mock(GetTableResponseBody.class);
    when(withConfig.getTableLocation()).thenReturn(location);
    when(withConfig.getConfig()).thenReturn(stamped);

    GetTableResponseBody withoutConfig = mock(GetTableResponseBody.class);
    when(withoutConfig.getTableLocation()).thenReturn(location);
    when(withoutConfig.getConfig()).thenReturn(null);

    TableApi mockTableApi = mock(TableApi.class);
    when(mockTableApi.getTableV1(anyString(), anyString()))
        .thenReturn(Mono.just(withConfig))
        .thenReturn(Mono.just(withoutConfig));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());

    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());
  }

  /**
   * Skip-reload after a GET that stops stamping must still send overlays from the bound config. The
   * server drops them; the client must not strip the default-aware signal.
   */
  @Test
  public void testDoRefreshSkipReloadStillSendsStampedDefaults() {
    String location = writeTempMetadata();
    Map<String, String> stamped =
        Collections.singletonMap(ReadBridge.COLUMN_DEFAULT_PREFIX + "2", "\"US\"");

    GetTableResponseBody withConfig = mock(GetTableResponseBody.class);
    when(withConfig.getTableLocation()).thenReturn(location);
    when(withConfig.getConfig()).thenReturn(stamped);

    GetTableResponseBody withoutConfig = mock(GetTableResponseBody.class);
    when(withoutConfig.getTableLocation()).thenReturn(location);
    when(withoutConfig.getConfig()).thenReturn(null);

    TableApi mockTableApi = mock(TableApi.class);
    when(mockTableApi.getTableV1(anyString(), anyString()))
        .thenReturn(Mono.just(withConfig))
        .thenReturn(Mono.just(withoutConfig));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());

    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());

    TableMetadata commit =
        tableWithSchema(
            "file:/tmp/rb-signal-skip-reload",
            new Schema(
                NestedField.optional(1, "id", Types.IntegerType.get()),
                NestedField.from(NestedField.optional(2, "country", Types.StringType.get()))
                    .withInitialDefault(Expressions.lit("US"))
                    .build()));
    Assertions.assertEquals(
        "US",
        SchemaParser.fromJson(ops.constructMetadataRequestBody(null, commit).getSchema())
            .findField(2)
            .initialDefault());
  }

  /** A later load from a new metadata location binds that response's config. */
  @Test
  public void testDoRefreshBindsNewConfigWhenLocationChanges() {
    // Same table UUID, two files: Iceberg reloads on location change and rejects a UUID mismatch.
    String[] locations = writeTempMetadataPair();
    String first = locations[0];
    String second = locations[1];
    Map<String, String> stamped =
        Collections.singletonMap("openhouse.read-bridge", "{\"read\":\"ON\"}");

    GetTableResponseBody withConfig = mock(GetTableResponseBody.class);
    when(withConfig.getTableLocation()).thenReturn(first);
    when(withConfig.getConfig()).thenReturn(stamped);

    GetTableResponseBody withoutConfig = mock(GetTableResponseBody.class);
    when(withoutConfig.getTableLocation()).thenReturn(second);
    when(withoutConfig.getConfig()).thenReturn(null);

    TableApi mockTableApi = mock(TableApi.class);
    when(mockTableApi.getTableV1(anyString(), anyString()))
        .thenReturn(Mono.just(withConfig))
        .thenReturn(Mono.just(withoutConfig));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());

    ops.doRefresh();
    Assertions.assertNull(ops.currentConfig());
  }

  /**
   * Iceberg rejects a UUID change after the loader returns. Config must stay paired with the
   * in-memory metadata that is still installed.
   */
  @Test
  public void testDoRefreshKeepsConfigWhenUuidCheckFails() {
    String first = writeTempMetadata();
    String second = writeTempMetadata();
    Map<String, String> stamped =
        Collections.singletonMap("openhouse.read-bridge", "{\"read\":\"ON\"}");
    Map<String, String> other =
        Collections.singletonMap("openhouse.read-bridge", "{\"read\":\"OFF\"}");

    GetTableResponseBody withConfig = mock(GetTableResponseBody.class);
    when(withConfig.getTableLocation()).thenReturn(first);
    when(withConfig.getConfig()).thenReturn(stamped);

    GetTableResponseBody mismatched = mock(GetTableResponseBody.class);
    when(mismatched.getTableLocation()).thenReturn(second);
    when(mismatched.getConfig()).thenReturn(other);

    TableApi mockTableApi = mock(TableApi.class);
    when(mockTableApi.getTableV1(anyString(), anyString()))
        .thenReturn(Mono.just(withConfig))
        .thenReturn(Mono.just(mismatched));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    ops.doRefresh();
    Assertions.assertSame(stamped, ops.currentConfig());

    Assertions.assertThrows(IllegalStateException.class, ops::doRefresh);
    Assertions.assertSame(stamped, ops.currentConfig());
  }

  private static String writeTempMetadata() {
    return writeTempMetadataPair()[0];
  }

  private static String[] writeTempMetadataPair() {
    TableMetadata created =
        TableMetadata.newTableMetadata(
            new Schema(NestedField.optional(1, "id", Types.IntegerType.get())),
            PartitionSpec.unpartitioned(),
            "file:/tmp/rb-refresh",
            Collections.emptyMap());
    try {
      Path first = java.nio.file.Files.createTempFile("oh-rb-", ".metadata.json");
      Path second = java.nio.file.Files.createTempFile("oh-rb-", ".metadata.json");
      first.toFile().deleteOnExit();
      second.toFile().deleteOnExit();
      TableMetadataParser.overwrite(created, Files.localOutput(first.toFile()));
      TableMetadataParser.overwrite(created, Files.localOutput(second.toFile()));
      return new String[] {first.toAbsolutePath().toString(), second.toAbsolutePath().toString()};
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static FileIO localFileIO() {
    return new FileIO() {
      @Override
      public InputFile newInputFile(String path) {
        return Files.localInput(path);
      }

      @Override
      public OutputFile newOutputFile(String path) {
        return Files.localOutput(path);
      }

      @Override
      public void deleteFile(String path) {
        new java.io.File(path).delete();
      }
    };
  }

  /** Bad config fails before FileIO so Iceberg does not retry the metadata read. */
  @Test
  public void testMalformedConfigFailsBeforeTouchingStorage() {
    TableApi mockTableApi = mock(TableApi.class);
    FileIO mockFileIO = mock(FileIO.class);
    GetTableResponseBody body = mock(GetTableResponseBody.class);
    // Non-null location would otherwise trigger a metadata load.
    when(body.getTableLocation()).thenReturn("/tmp/does-not-matter/metadata.json");
    when(body.getConfig())
        .thenReturn(
            Collections.singletonMap("openhouse.read-bridge.column-default.7", "{bad json"));
    when(mockTableApi.getTableV1(anyString(), anyString())).thenReturn(Mono.just(body));

    OpenHouseTableOperations ops =
        OpenHouseTableOperations.builder()
            .tableIdentifier(TableIdentifier.of("db", "tbl"))
            .fileIO(mockFileIO)
            .tableApi(mockTableApi)
            .snapshotApi(mock(SnapshotApi.class))
            .cluster("cluster")
            .build();

    Tasks.UnrecoverableException thrown =
        Assertions.assertThrows(Tasks.UnrecoverableException.class, ops::doRefresh);
    Assertions.assertInstanceOf(ReadBridgeException.class, thrown.getCause());
    Assertions.assertEquals(
        ReadBridgeException.Kind.UNUSABLE_CONFIG,
        ((ReadBridgeException) thrown.getCause()).getKind());
    Assertions.assertTrue(thrown.getMessage().contains("db.tbl"));
    verifyNoInteractions(mockFileIO);
  }

  /** A default that does not fit its column fails the load the way the server words it. */
  @Test
  public void testDefaultThatDoesNotFitFailsAsColumnDefaultUnusable() {
    String location = writeTempMetadata();
    TableApi mockTableApi = mock(TableApi.class);
    GetTableResponseBody body = mock(GetTableResponseBody.class);
    when(body.getTableLocation()).thenReturn(location);
    when(body.getConfig())
        .thenReturn(Collections.singletonMap(ReadBridge.COLUMN_DEFAULT_PREFIX + "1", "8000000000"));
    when(mockTableApi.getTableV1(anyString(), anyString())).thenReturn(Mono.just(body));

    OpenHouseTableOperations ops = refreshableOps(mockTableApi, localFileIO());
    Tasks.UnrecoverableException thrown =
        Assertions.assertThrows(Tasks.UnrecoverableException.class, ops::doRefresh);

    Assertions.assertTrue(
        thrown
            .getMessage()
            .startsWith(
                "COLUMN_DEFAULT_UNUSABLE: OpenHouse cannot apply the column defaults declared on"
                    + " db.tbl (TYPE_MISMATCH, column id, field ID 1)"),
        thrown.getMessage());
  }

  /** Config arrives as a string map on the table-load JSON. */
  @Test
  public void testConfigDeserializeFromResponse() throws Exception {
    ObjectMapper mapper = ApiClient.createDefaultObjectMapper(null);
    String json =
        "{\"tableId\":\"tbl\",\"databaseId\":\"db\",\"config\":{"
            + "\"openhouse.read-bridge\":\"{\\\"read\\\":\\\"ON\\\"}\"}}";

    GetTableResponseBody body = mapper.readValue(json, GetTableResponseBody.class);
    Map<String, String> config = body.getConfig();
    Assertions.assertNotNull(config);
    // Channel does not parse the value.
    Assertions.assertEquals("{\"read\":\"ON\"}", config.get("openhouse.read-bridge"));
  }

  /** Unknown JSON fields and unknown config keys are carried, not rejected. */
  @Test
  public void testConfigToleratesUnknownFields() throws Exception {
    ObjectMapper mapper = ApiClient.createDefaultObjectMapper(null);
    String json =
        "{\"tableId\":\"tbl\",\"databaseId\":\"db\",\"someFutureField\":\"x\",\"config\":{"
            + "\"openhouse.unknown-feature\":\"whatever\"}}";

    GetTableResponseBody body = mapper.readValue(json, GetTableResponseBody.class);
    Map<String, String> config = body.getConfig();
    Assertions.assertNotNull(config);
    Assertions.assertEquals("whatever", config.get("openhouse.unknown-feature"));
  }

  @Test
  public void constructMetadataRequestBody_sendsStampedIdsKeepsUnstampedColumnDefaults() {
    TableMetadata commit =
        tableWithSchema(
            "file:/tmp/rb-sanitize-ops-c",
            new Schema(
                NestedField.optional(1, "id", Types.IntegerType.get()),
                NestedField.from(NestedField.optional(2, "country", Types.StringType.get()))
                    .withInitialDefault(Expressions.lit("US"))
                    .build(),
                NestedField.from(NestedField.optional(3, "email", Types.StringType.get()))
                    .withInitialDefault(Expressions.lit("none"))
                    .build()));

    OpenHouseTableOperations ops = refreshableOps(mock(TableApi.class));
    ops.setCurrentConfig(
        Collections.singletonMap(ReadBridge.COLUMN_DEFAULT_PREFIX + "2", "\"US\""));

    CreateUpdateTableRequestBody body = ops.constructMetadataRequestBody(null, commit);
    Schema sent = SchemaParser.fromJson(body.getSchema());

    Assertions.assertEquals("US", sent.findField(2).initialDefault());
    Assertions.assertEquals("none", sent.findField(3).initialDefault());
    Assertions.assertEquals("email", sent.findField(3).name());
  }

  @Test
  public void constructMetadataRequestBody_withoutConfigLeavesWriterDefaults() {
    TableMetadata commit =
        tableWithSchema(
            "file:/tmp/rb-sanitize-create",
            new Schema(
                NestedField.from(NestedField.optional(1, "country", Types.StringType.get()))
                    .withInitialDefault(Expressions.lit("US"))
                    .build()));

    CreateUpdateTableRequestBody body =
        refreshableOps(mock(TableApi.class)).constructMetadataRequestBody(null, commit);

    Assertions.assertEquals(
        "US", SchemaParser.fromJson(body.getSchema()).findField(1).initialDefault());
  }

  /**
   * {@link TableMetadata#newTableMetadata} reassigns ids and drops defaults. Put this schema back
   * so PUT tests can see writer/overlay defaults.
   */
  private static TableMetadata tableWithSchema(String location, Schema schema) {
    TableMetadata created =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), location, Collections.emptyMap());
    try {
      ObjectMapper mapper = new ObjectMapper();
      ObjectNode root = (ObjectNode) mapper.readTree(TableMetadataParser.toJson(created));
      Schema kept =
          new Schema(
              created.currentSchemaId(),
              schema.columns(),
              schema.getAliases(),
              schema.identifierFieldIds());
      ((ArrayNode) root.get("schemas")).set(0, mapper.readTree(SchemaParser.toJson(kept)));
      return TableMetadataParser.fromJson(
          created.metadataFileLocation(), mapper.writeValueAsString(root));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * A snapshot that round-trips through {@link SnapshotParser}, so commits carrying it exercise the
   * real request-body serialization rather than a mock.
   */
  private static final String SNAPSHOT_JSON =
      "{\"snapshot-id\":3051729675574597004,\"timestamp-ms\":1515100955770,"
          + "\"summary\":{\"operation\":\"append\"},"
          + "\"manifest-list\":\"file:/tmp/manifest-list-1.avro\"}";

  /** The {@code (base, metadata)} pair handed to {@code doCommit}. */
  private static final class Commit {
    private final TableMetadata base;
    private final TableMetadata metadata;

    Commit(TableMetadata base, TableMetadata metadata) {
      this.base = base;
      this.metadata = metadata;
    }
  }

  /**
   * A commit against an existing table that carries both a metadata change and a snapshot change.
   *
   * <p>This single shape is the crux of the routing problem: Iceberg's {@code BaseTransaction}
   * funnels a replace transaction and an ordinary transaction (say, a schema evolution plus an
   * append) into the identical {@code ops.commit(base, metadata)} call, so both arrive looking
   * exactly like this. Routing therefore has to come from the transaction that produced the commit,
   * never from the diff.
   */
  private static Commit metadataAndSnapshotsUpdated() {
    TableMetadata base = mock(TableMetadata.class);
    TableMetadata metadata = mock(TableMetadata.class);

    when(base.schema()).thenReturn(mock(Schema.class));
    when(metadata.schema()).thenReturn(mock(Schema.class));
    when(base.properties()).thenReturn(ImmutableMap.of());
    when(metadata.properties()).thenReturn(ImmutableMap.of("a", "b"));
    when(base.metadataFileLocation()).thenReturn("file:/tmp/v1.metadata.json");

    when(base.snapshots()).thenReturn(Collections.emptyList());
    when(metadata.snapshots())
        .thenReturn(Collections.singletonList(SnapshotParser.fromJson(SNAPSHOT_JSON)));
    when(base.refs()).thenReturn(Collections.emptyMap());
    when(metadata.refs()).thenReturn(Collections.emptyMap());

    return new Commit(base, metadata);
  }

  /** Properties differ, snapshots and refs do not, so doCommit takes the metadata branch. */
  private static Commit onlyMetadataUpdated() {
    TableMetadata base = mock(TableMetadata.class);
    TableMetadata metadata = mock(TableMetadata.class);

    Schema schema = mock(Schema.class);
    when(base.schema()).thenReturn(schema);
    when(metadata.schema()).thenReturn(schema);
    when(schema.sameSchema(schema)).thenReturn(true);
    when(base.properties()).thenReturn(ImmutableMap.of());
    when(metadata.properties()).thenReturn(ImmutableMap.of("a", "b"));
    when(base.metadataFileLocation()).thenReturn("file:/tmp/v1.metadata.json");

    when(base.snapshots()).thenReturn(Collections.emptyList());
    when(metadata.snapshots()).thenReturn(Collections.emptyList());
    when(base.refs()).thenReturn(Collections.emptyMap());
    when(metadata.refs()).thenReturn(Collections.emptyMap());

    return new Commit(base, metadata);
  }

  /** Every field doCommit compares is equal, so neither flag is set. */
  private static Commit nothingUpdated() {
    TableMetadata base = mock(TableMetadata.class);
    TableMetadata metadata = mock(TableMetadata.class);

    Schema schema = mock(Schema.class);
    PartitionSpec spec = mock(PartitionSpec.class);
    SortOrder sortOrder = mock(SortOrder.class);
    when(base.schema()).thenReturn(schema);
    when(metadata.schema()).thenReturn(schema);
    when(schema.sameSchema(schema)).thenReturn(true);
    when(base.properties()).thenReturn(ImmutableMap.of("a", "b"));
    when(metadata.properties()).thenReturn(ImmutableMap.of("a", "b"));
    when(base.spec()).thenReturn(spec);
    when(metadata.spec()).thenReturn(spec);
    when(base.sortOrder()).thenReturn(sortOrder);
    when(metadata.sortOrder()).thenReturn(sortOrder);
    when(base.metadataFileLocation()).thenReturn("file:/tmp/v1.metadata.json");

    when(base.snapshots()).thenReturn(Collections.emptyList());
    when(metadata.snapshots()).thenReturn(Collections.emptyList());
    when(base.refs()).thenReturn(Collections.emptyMap());
    when(metadata.refs()).thenReturn(Collections.emptyMap());

    return new Commit(base, metadata);
  }

  private OpenHouseTableOperationsForTest opsFor(SnapshotApi snapshotApi) {
    return new OpenHouseTableOperationsForTest(
        TableIdentifier.of("a", "b"),
        mock(FileIO.class),
        mock(TableApi.class),
        snapshotApi,
        "cluster");
  }

  private static SnapshotApi acceptingSnapshotApi() {
    SnapshotApi snapshotApi = mock(SnapshotApi.class);
    when(snapshotApi.putSnapshotsV1(anyString(), anyString(), any())).thenReturn(Mono.empty());
    return snapshotApi;
  }

  /** The {@code replaceCommit} flag on the {@code nth} snapshot request the client sent. */
  private static Boolean sentReplaceCommitFlag(SnapshotApi snapshotApi, int nth) {
    ArgumentCaptor<IcebergSnapshotsRequestBody> captor =
        ArgumentCaptor.forClass(IcebergSnapshotsRequestBody.class);
    verify(snapshotApi, times(nth)).putSnapshotsV1(eq("db"), eq("tbl"), captor.capture());
    return captor.getAllValues().get(nth - 1).getCreateUpdateTableRequestBody().getReplaceCommit();
  }

  /** Commits are ordinary updates until the catalog declares a replace transaction. */
  @Test
  public void testNotAReplaceTransactionByDefault() {
    Assertions.assertFalse(refreshableOps(mock(TableApi.class)).isReplaceTransaction());
  }

  /**
   * The regression this guards: an ordinary transaction that updates metadata and appends a
   * snapshot in one commit must stay an update. This diff used to be read as an RTAS and sent as a
   * replace commit, which makes the server rebuild the table from scratch — dropping schema and
   * partition history, and demanding replace privileges — instead of updating it.
   */
  @Test
  public void testMetadataAndSnapshotUpdateIsNotAReplaceCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    Commit commit = metadataAndSnapshotsUpdated();

    ops.doCommit(commit.base, commit.metadata);

    Assertions.assertFalse(sentReplaceCommitFlag(snapshotApi, 1));
  }

  /** The very same diff, once the catalog marks it as a replace, is sent as a replace commit. */
  @Test
  public void testMarkedTransactionSendsReplaceCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.markReplaceTransaction();
    Commit commit = metadataAndSnapshotsUpdated();

    ops.doCommit(commit.base, commit.metadata);

    Assertions.assertTrue(sentReplaceCommitFlag(snapshotApi, 1));
  }

  /**
   * A replace with no base is not a replace: there is no table to swap out, so the commit falls
   * back to a plain snapshot put rather than asking the server to replace a table it cannot find.
   */
  @Test
  public void testReplaceTransactionWithoutBaseIsNotAReplaceCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.markReplaceTransaction();

    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.properties()).thenReturn(ImmutableMap.of("a", "b"));
    when(metadata.snapshots())
        .thenReturn(Collections.singletonList(SnapshotParser.fromJson(SNAPSHOT_JSON)));
    when(metadata.refs()).thenReturn(Collections.emptyMap());

    ops.doCommit(null, metadata);

    Assertions.assertFalse(sentReplaceCommitFlag(snapshotApi, 1));
  }

  /**
   * The replace intent is one-shot. A transaction's table can outlive {@code commitTransaction}, so
   * once the replace lands, later commits on the same instance must go back to being updates.
   */
  @Test
  public void testReplaceIntentClearedAfterSuccessfulCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.markReplaceTransaction();

    Commit replace = metadataAndSnapshotsUpdated();
    ops.doCommit(replace.base, replace.metadata);
    Assertions.assertTrue(sentReplaceCommitFlag(snapshotApi, 1));
    Assertions.assertFalse(ops.isReplaceTransaction());

    Commit followUp = metadataAndSnapshotsUpdated();
    ops.doCommit(followUp.base, followUp.metadata);
    Assertions.assertFalse(sentReplaceCommitFlag(snapshotApi, 2));
  }

  /**
   * Iceberg retries a failed replace against this same instance, so a {@link CommitFailedException}
   * has to leave the intent standing — otherwise the retry would silently degrade into a plain
   * update and only half-apply the replace.
   */
  @Test
  public void testReplaceIntentSurvivesCommitFailure() {
    SnapshotApi snapshotApi = mock(SnapshotApi.class);
    WebClientResponseException conflict = mock(WebClientResponseException.Conflict.class);
    when(conflict.getStatusCode()).thenReturn(HttpStatus.CONFLICT);
    when(snapshotApi.putSnapshotsV1(anyString(), anyString(), any()))
        .thenReturn(Mono.error(conflict))
        .thenReturn(Mono.empty());

    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.markReplaceTransaction();

    Commit attempt = metadataAndSnapshotsUpdated();
    Assertions.assertThrows(
        CommitFailedException.class, () -> ops.doCommit(attempt.base, attempt.metadata));
    Assertions.assertTrue(ops.isReplaceTransaction());

    Commit retry = metadataAndSnapshotsUpdated();
    ops.doCommit(retry.base, retry.metadata);

    Assertions.assertTrue(sentReplaceCommitFlag(snapshotApi, 2));
    Assertions.assertFalse(ops.isReplaceTransaction());
  }

  // ---------------------------------------------------------------------------------------------
  // Pre-commit hook
  // ---------------------------------------------------------------------------------------------

  /** Records the context it was given and lets the commit through. */
  private static final class RecordingHook implements PreCommitHook {
    private PreCommitHookContext context;

    @Override
    public void evaluate(PreCommitHookContext context) {
      this.context = context;
    }
  }

  /**
   * Same as {@link #contextSeenBy}, but a second hook rejects so the commit stops before doCommit
   * reaches the server. Used where the branch under test would need the whole API stubbed.
   */
  private PreCommitHookContext contextSeenByStoppedCommit(
      OpenHouseTableOperationsForTest ops, Commit commit) {
    RecordingHook hook = new RecordingHook();
    ops.withPreCommit(hook);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("STOP", "stop before the commit is sent");
        });

    Assertions.assertThrows(
        RuntimeException.class, () -> ops.doCommit(commit.base, commit.metadata));

    return hook.context;
  }

  /** Runs a commit through a recording hook and hands back what the hook saw. */
  private PreCommitHookContext contextSeenBy(OpenHouseTableOperationsForTest ops, Commit commit) {
    RecordingHook hook = new RecordingHook();
    ops.withPreCommit(hook);
    ops.doCommit(commit.base, commit.metadata);
    return hook.context;
  }

  /** Registration is fluent, so it can be chained onto a freshly built instance. */
  /**
   * Opts a commit's table in to pre-commit hooks. The hooks are off unless the table carries {@code
   * openhouse.preCommitHooksEnabled=true}, so a commit a hook is meant to see says so.
   *
   * <p>Set on both sides, so a fixture whose two sides are otherwise equal still reads as
   * unchanged.
   */
  private static Commit hooksEnabled(Commit commit) {
    if (commit.base != null) {
      Map<String, String> baseProperties = commit.base.properties();
      when(commit.base.properties()).thenReturn(withHooksEnabled(baseProperties));
    }
    Map<String, String> metadataProperties = commit.metadata.properties();
    when(commit.metadata.properties()).thenReturn(withHooksEnabled(metadataProperties));
    return commit;
  }

  private static Map<String, String> withHooksEnabled(Map<String, String> properties) {
    return ImmutableMap.<String, String>builder()
        .putAll(properties)
        .put(OpenHouseTableOperations.PRE_COMMIT_HOOKS_ENABLED_KEY, "true")
        .build();
  }

  @Test
  public void testWithPreCommitReturnsTheSameInstance() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());

    Assertions.assertSame(ops, ops.withPreCommit(PreCommitHook.NOOP));
  }

  /** A null hook fails at registration, not on the first commit that tries to run it. */
  @Test
  public void testARegisteredHookCannotBeNull() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());

    Assertions.assertThrows(NullPointerException.class, () -> ops.withPreCommit(null));
  }

  /** With no hook registered, commits behave exactly as they did before. */
  @Test
  public void testNoHookIsRegisteredByDefault() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    opsFor(snapshotApi).doCommit(commit.base, commit.metadata);

    verify(snapshotApi, times(1)).putSnapshotsV1(eq("db"), eq("tbl"), any());
  }

  /**
   * A registered hook does nothing until the table opts in, so a hook registered catalog-wide can
   * be rolled out table by table rather than lighting up every table at once.
   */
  @Test
  public void testHooksDoNotRunUntilTheTableOptsIn() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
        });
    Commit commit = metadataAndSnapshotsUpdated();

    ops.doCommit(commit.base, commit.metadata);

    verify(snapshotApi, times(1)).putSnapshotsV1(eq("db"), eq("tbl"), any());
  }

  /**
   * The flag is read from the table as it is now, not from the commit, so a commit that clears the
   * property is still judged by the hooks the table had when it started.
   */
  @Test
  public void testACommitCannotSwitchOffTheHooksThatJudgeIt() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
        });
    Commit commit =
        snapshotCommitWithProperties(
            ImmutableMap.of(OpenHouseTableOperations.PRE_COMMIT_HOOKS_ENABLED_KEY, "true"),
            ImmutableMap.of(OpenHouseTableOperations.PRE_COMMIT_HOOKS_ENABLED_KEY, "false"));

    Assertions.assertThrows(
        ValidationException.class, () -> ops.doCommit(commit.base, commit.metadata));

    verifyNoInteractions(snapshotApi);
  }

  /**
   * The same rule the other way round: turning it on applies from the next commit, not this one.
   */
  @Test
  public void testTurningTheFlagOnAppliesToTheNextCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
        });
    Commit commit =
        snapshotCommitWithProperties(
            ImmutableMap.of(),
            ImmutableMap.of(OpenHouseTableOperations.PRE_COMMIT_HOOKS_ENABLED_KEY, "true"));

    ops.doCommit(commit.base, commit.metadata);

    verify(snapshotApi, times(1)).putSnapshotsV1(eq("db"), eq("tbl"), any());
  }

  /** A create has no current state to read the flag from, so the commit's own properties decide. */
  @Test
  public void testACreateReadsTheFlagFromTheCommitItself() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
        });
    Commit commit =
        snapshotCommitWithProperties(
            ImmutableMap.of(),
            ImmutableMap.of(OpenHouseTableOperations.PRE_COMMIT_HOOKS_ENABLED_KEY, "true"));

    Assertions.assertThrows(ValidationException.class, () -> ops.doCommit(null, commit.metadata));

    verifyNoInteractions(snapshotApi);
  }

  /**
   * The point of the hook: a rejected commit never reaches the service, so the table is left
   * exactly as it was.
   */
  @Test
  public void testARejectedCommitIsNeverSent() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    Assertions.assertThrows(
        ValidationException.class, () -> ops.doCommit(commit.base, commit.metadata));

    verifyNoInteractions(snapshotApi);
  }

  /** A rejected commit says why, so the message is usable without opening a log. */
  @Test
  public void testARejectedCommitExplainsItself() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.validation("ROW_COUNT", "expected > 0, got 0");
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    ValidationException thrown =
        Assertions.assertThrows(
            ValidationException.class, () -> ops.doCommit(commit.base, commit.metadata));

    Assertions.assertTrue(thrown.getMessage().contains("ROW_COUNT"));
    Assertions.assertTrue(thrown.getMessage().contains("expected > 0, got 0"));
  }

  /**
   * A check that could not reach a verdict is worth retrying, so it surfaces as the exception
   * Iceberg's commit loop retries on.
   */
  @Test
  public void testAFailedCheckIsRetryable() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());
    ops.withPreCommit(
        context -> {
          throw PreCommitHookRejectedException.operational(
              "UNAVAILABLE", "validator unreachable", new java.io.IOException("connect timed out"));
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    Assertions.assertThrows(
        CommitFailedException.class, () -> ops.doCommit(commit.base, commit.metadata));
  }

  /**
   * The other half of that contract: a commit the hook rejected on its merits must not be retried,
   * because every attempt fails the same way. {@code ValidationException} is unrelated to {@code
   * CommitFailedException}, so Iceberg's commit loop lets it straight through.
   */
  @Test
  public void testARejectedCommitIsNotRetried() {
    Assertions.assertFalse(
        CommitFailedException.class.isAssignableFrom(ValidationException.class),
        "a rejected commit must not look retryable to Iceberg");
  }

  /** The hook is told which branch doCommit is taking, rather than having to work it out. */
  @Test
  public void testTheHookIsToldTheOperation() {
    PreCommitHookContext context =
        contextSeenBy(opsFor(acceptingSnapshotApi()), hooksEnabled(metadataAndSnapshotsUpdated()));

    Assertions.assertEquals(PreCommitHookOperation.SNAPSHOT, context.getOperation());
  }

  /** A replace is only visible in the transaction, never in the diff, so it has to be passed. */
  @Test
  public void testTheHookIsToldAboutAReplace() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());
    ops.markReplaceTransaction();

    PreCommitHookContext context = contextSeenBy(ops, hooksEnabled(metadataAndSnapshotsUpdated()));

    Assertions.assertEquals(PreCommitHookOperation.REPLACE, context.getOperation());
    Assertions.assertTrue(context.isReplaceTransaction());
  }

  /**
   * The replace flag with no base is still a create: there is nothing to replace. {@code
   * OpenHouseCatalog} does not produce this state, since it routes a {@code CREATE OR REPLACE} of a
   * missing table to a plain create, so this covers an integrator calling {@code
   * markReplaceTransaction} itself. The hook can still see what the writer asked for.
   */
  @Test
  public void testTheReplaceFlagWithoutABaseIsStillACreate() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());
    ops.markReplaceTransaction();

    PreCommitHookContext context =
        contextSeenBy(ops, new Commit(null, hooksEnabled(metadataAndSnapshotsUpdated()).metadata));

    Assertions.assertFalse(context.getBase().isPresent());
    Assertions.assertEquals(PreCommitHookOperation.SNAPSHOT, context.getOperation());
    Assertions.assertTrue(context.isReplaceTransaction());
  }

  /**
   * A commit that only evolves schema, partitioning, sort order or properties takes its own branch
   * in doCommit, so the hook is told that rather than SNAPSHOT.
   */
  @Test
  public void testTheHookIsToldWhenOnlyMetadataChanged() {
    PreCommitHookContext context =
        contextSeenByStoppedCommit(
            opsFor(acceptingSnapshotApi()), hooksEnabled(onlyMetadataUpdated()));

    Assertions.assertEquals(PreCommitHookOperation.METADATA, context.getOperation());
  }

  /** Nothing is sent when nothing changed, but the hook still runs and is told so. */
  @Test
  public void testTheHookIsToldWhenNothingChanged() {
    PreCommitHookContext context =
        contextSeenBy(opsFor(acceptingSnapshotApi()), hooksEnabled(nothingUpdated()));

    Assertions.assertEquals(PreCommitHookOperation.NOOP, context.getOperation());
  }

  /** The hook gets the table it is checking, so one hook instance can serve many tables. */
  @Test
  public void testTheHookIsToldWhichTable() {
    PreCommitHookContext context =
        contextSeenBy(opsFor(acceptingSnapshotApi()), hooksEnabled(metadataAndSnapshotsUpdated()));

    Assertions.assertEquals(TableIdentifier.of("a", "b"), context.getTableIdentifier());
    Assertions.assertEquals("cluster", context.getCluster());
  }

  /**
   * A hook that throws {@code CommitFailedException} would be retried by Iceberg's commit loop and
   * fail the same way every time, so it is reported as the bug it is rather than passed on.
   */
  @Test
  public void testAHookThatThrowsCommitFailedExceptionIsABug() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw new CommitFailedException("thrown by a hook that should not throw this");
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    Assertions.assertThrows(
        IllegalStateException.class, () -> ops.doCommit(commit.base, commit.metadata));

    verifyNoInteractions(snapshotApi);
  }

  /**
   * The other half: {@code CommitStateUnknownException} says a commit may have landed, which is the
   * wrong thing to say about one that was never sent.
   */
  @Test
  public void testAHookThatThrowsCommitStateUnknownExceptionIsABug() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(
        context -> {
          throw new CommitStateUnknownException(new RuntimeException("boom"));
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    IllegalStateException thrown =
        Assertions.assertThrows(
            IllegalStateException.class, () -> ops.doCommit(commit.base, commit.metadata));

    Assertions.assertTrue(thrown.getMessage().contains("CommitStateUnknownException"));
    verifyNoInteractions(snapshotApi);
  }

  /**
   * Only the two commit exceptions are translated. Anything else a hook throws is a bug in that
   * hook, and it stops the commit as it is rather than being dressed up as something else.
   */
  @Test
  public void testAnyOtherExceptionFromAHookStopsTheCommit() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    IllegalArgumentException bug = new IllegalArgumentException("thrown by a buggy hook");
    ops.withPreCommit(
        context -> {
          throw bug;
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    Assertions.assertSame(
        bug,
        Assertions.assertThrows(
            IllegalArgumentException.class, () -> ops.doCommit(commit.base, commit.metadata)));

    verifyNoInteractions(snapshotApi);
  }

  /** The name says which hook rejected, which is what makes the message useful with several. */
  @Test
  public void testARejectedCommitNamesTheHook() {
    OpenHouseTableOperationsForTest ops = opsFor(acceptingSnapshotApi());
    ops.withPreCommit(
        new PreCommitHook() {
          @Override
          public void evaluate(PreCommitHookContext context) throws PreCommitHookRejectedException {
            throw PreCommitHookRejectedException.validation("ROW_COUNT", "0 rows");
          }

          @Override
          public String getName() {
            return "row-count-check";
          }
        });
    Commit commit = hooksEnabled(metadataAndSnapshotsUpdated());

    ValidationException thrown =
        Assertions.assertThrows(
            ValidationException.class, () -> ops.doCommit(commit.base, commit.metadata));

    Assertions.assertTrue(thrown.getMessage().contains("row-count-check"));
  }

  /** A hook that does not name itself still gets one, so the interface stays a lambda. */
  @Test
  public void testAHookHasAUsableDefaultName() {
    PreCommitHook hook = new RecordingHook();

    Assertions.assertEquals("RecordingHook", hook.getName());
  }

  // ---------------------------------------------------------------------------------------------
  // A worked example
  // ---------------------------------------------------------------------------------------------

  /**
   * The shape of hook an integrator writes, as opposed to the doubles above: a governance rule that
   * refuses to let a table lose a property it already carries.
   *
   * <p>It exists so the usage example in the docs is compiled rather than hand-written, and so the
   * accessors a real check reaches for are exercised together: the operation, the optional base,
   * and the metadata being committed.
   */
  private static final class RequiredPropertyHook implements PreCommitHook {
    private final String key;

    RequiredPropertyHook(String key) {
      this.key = key;
    }

    @Override
    public String getName() {
      return "required-property";
    }

    @Override
    public void evaluate(PreCommitHookContext context) throws PreCommitHookRejectedException {
      if (context.getOperation() == PreCommitHookOperation.NOOP) {
        return;
      }
      // A create has no base, so there is no property to have lost.
      Optional<TableMetadata> base = context.getBase();
      if (!base.isPresent() || !base.get().properties().containsKey(key)) {
        return;
      }
      if (!context.getMetadata().properties().containsKey(key)) {
        throw PreCommitHookRejectedException.validation(
            "missing-required-property", "commit drops required property " + key);
      }
    }
  }

  /** A snapshot-appending commit whose two sides carry the given properties. */
  private static Commit snapshotCommitWithProperties(
      Map<String, String> baseProperties, Map<String, String> metadataProperties) {
    TableMetadata base = mock(TableMetadata.class);
    TableMetadata metadata = mock(TableMetadata.class);

    when(base.schema()).thenReturn(mock(Schema.class));
    when(metadata.schema()).thenReturn(mock(Schema.class));
    when(base.properties()).thenReturn(baseProperties);
    when(metadata.properties()).thenReturn(metadataProperties);
    when(base.metadataFileLocation()).thenReturn("file:/tmp/v1.metadata.json");

    when(base.snapshots()).thenReturn(Collections.emptyList());
    when(metadata.snapshots())
        .thenReturn(Collections.singletonList(SnapshotParser.fromJson(SNAPSHOT_JSON)));
    when(base.refs()).thenReturn(Collections.emptyMap());
    when(metadata.refs()).thenReturn(Collections.emptyMap());

    return new Commit(base, metadata);
  }

  /** The example hook stops a commit that drops the property, and the failure names both. */
  @Test
  public void testTheExampleHookRejectsACommitThatDropsARequiredProperty() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(new RequiredPropertyHook("owner"));
    Commit commit =
        hooksEnabled(
            snapshotCommitWithProperties(
                ImmutableMap.of("owner", "team"), ImmutableMap.of("a", "b")));

    ValidationException thrown =
        Assertions.assertThrows(
            ValidationException.class, () -> ops.doCommit(commit.base, commit.metadata));

    Assertions.assertTrue(thrown.getMessage().contains("required-property"));
    Assertions.assertTrue(thrown.getMessage().contains("missing-required-property"));
    verifyNoInteractions(snapshotApi);
  }

  /** The same hook lets the commit through when the property survives. */
  @Test
  public void testTheExampleHookAllowsACommitThatKeepsTheProperty() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(new RequiredPropertyHook("owner"));
    Commit commit =
        hooksEnabled(
            snapshotCommitWithProperties(
                ImmutableMap.of("owner", "team"), ImmutableMap.of("owner", "team", "a", "b")));

    ops.doCommit(commit.base, commit.metadata);

    verify(snapshotApi, times(1)).putSnapshotsV1(anyString(), anyString(), any());
  }

  /** A create arrives with no base, so the hook has nothing to compare and allows it. */
  @Test
  public void testTheExampleHookAllowsACreate() {
    SnapshotApi snapshotApi = acceptingSnapshotApi();
    OpenHouseTableOperationsForTest ops = opsFor(snapshotApi);
    ops.withPreCommit(new RequiredPropertyHook("owner"));
    Commit commit =
        hooksEnabled(snapshotCommitWithProperties(ImmutableMap.of(), ImmutableMap.of("a", "b")));

    ops.doCommit(null, commit.metadata);

    verify(snapshotApi, times(1)).putSnapshotsV1(anyString(), anyString(), any());
  }
}
