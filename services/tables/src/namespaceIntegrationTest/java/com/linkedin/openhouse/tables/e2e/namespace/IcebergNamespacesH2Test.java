package com.linkedin.openhouse.tables.e2e.namespace;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.openhouse.HouseTablesSpringApplication;
import com.linkedin.openhouse.housetables.client.api.NamespaceApi;
import com.linkedin.openhouse.housetables.client.invoker.ApiClient;
import com.linkedin.openhouse.housetables.model.NamespaceMetadata;
import com.linkedin.openhouse.housetables.services.NamespacesService;
import com.linkedin.openhouse.internal.catalog.repository.HouseNamespaceRepositoryImpl;
import com.linkedin.openhouse.tables.authorization.AuthorizationHandler;
import com.linkedin.openhouse.tables.authorization.Privileges;
import com.linkedin.openhouse.tables.controller.IcebergNamespacesController;
import com.linkedin.openhouse.tables.exception.NamespaceExceptionHandler;
import com.linkedin.openhouse.tables.model.DatabaseDto;
import com.linkedin.openhouse.tables.services.NamespacesServiceImpl;
import com.linkedin.openhouse.tables.utils.AuthorizationUtils;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/** Exercises Tables HTTP translation through the generated HTS client and a live H2 service. */
@SpringBootTest(
    classes = HouseTablesSpringApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
      "cluster.housetables.database.type=IN_MEMORY",
      "cluster.housetables.database.url=jdbc:h2:mem:namespace_roundtrip;MODE=MYSQL;DB_CLOSE_DELAY=-1",
      "cluster.storage.root-path=build/namespace-storage",
      "spring.jpa.hibernate.ddl-auto=none",
      "spring.sql.init.mode=always",
      "spring.jpa.defer-datasource-initialization=true",
      "spring.autoconfigure.exclude="
          + "org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration,"
          + "org.springframework.boot.actuate.autoconfigure.security.servlet.ManagementWebSecurityAutoConfiguration"
    })
@DirtiesContext
class IcebergNamespacesH2Test {
  @LocalServerPort private int port;
  @Autowired private DataSource dataSource;
  @SpyBean private NamespacesService namespaceStorage;
  private MockMvc mvc;
  private AuthorizationHandler authorizationHandler;

  @BeforeEach
  void setUp() {
    ApiClient client = new ApiClient();
    client.setBasePath("http://localhost:" + port);
    authorizationHandler = mock(AuthorizationHandler.class);
    when(authorizationHandler.checkAccessDecision(anyString(), any(DatabaseDto.class), any()))
        .thenReturn(true);
    AuthorizationUtils authorizationUtils = new AuthorizationUtils();
    ReflectionTestUtils.setField(authorizationUtils, "authorizationHandler", authorizationHandler);
    NamespacesServiceImpl service =
        new NamespacesServiceImpl(
            new HouseNamespaceRepositoryImpl(new NamespaceApi(client)), authorizationUtils);
    mvc =
        MockMvcBuilders.standaloneSetup(new IcebergNamespacesController(service))
            .setControllerAdvice(new NamespaceExceptionHandler())
            .setMessageConverters(new MappingJackson2HttpMessageConverter())
            .build();
  }

  @Test
  void createLoadSparseUpdateAndDropRoundTrip() throws Exception {
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"namespace\":[\"RoundTrip\"],\"properties\":{\"a\":\"1\",\"b\":\"2\"}}"))
        .andExpect(status().isOk());
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"namespace\":[\"ROUNDTRIP\"]}"))
        .andExpect(status().isConflict())
        .andExpect(jsonPath("$.error.code").value(409))
        .andExpect(jsonPath("$.error.type").value("AlreadyExistsException"));
    mvc.perform(
            post("/v1/foo/namespaces/ROUNDTRIP/properties")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"updates\":{\"c\":\"3\"},\"removals\":[\"b\",\"d\"]}"))
        .andExpect(status().isOk())
        .andExpect(
            content().json("{\"updated\":[\"c\"],\"removed\":[\"b\"],\"missing\":[\"d\"]}", true));
    mvc.perform(get("/v1/foo/namespaces/ROUNDTRIP"))
        .andExpect(status().isOk())
        .andExpect(
            content()
                .json(
                    "{\"namespace\":[\"RoundTrip\"],\"properties\":{\"a\":\"1\",\"c\":\"3\"}}",
                    true));
    mvc.perform(delete("/v1/foo/namespaces/roundtrip")).andExpect(status().isNoContent());
    mvc.perform(get("/v1/foo/namespaces/roundtrip"))
        .andExpect(status().isNotFound())
        .andExpect(jsonPath("$.error.code").value(404))
        .andExpect(jsonPath("$.error.type").value("NoSuchNamespaceException"));
  }

  @Test
  void createAndSparseUpdateLimitValueBytesNotCharacters() throws Exception {
    String atLimit = "😀".repeat(1024);
    String oversized = atLimit + "a";
    String root = "/v1/foo/namespaces";
    Map<String, Object> create =
        Map.of("namespace", List.of("value_limit"), "properties", Map.of("key", oversized));
    String message = "Each namespace property value may contain at most 4096 UTF-8 bytes";
    postJson(root, create)
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.error.message").value(message));
    postJson(
            root, Map.of("namespace", List.of("value_limit"), "properties", Map.of("key", atLimit)))
        .andExpect(status().isOk());
    postJson(root + "/value_limit/properties", Map.of("updates", Map.of("key", oversized)))
        .andExpect(status().isBadRequest())
        .andExpect(jsonPath("$.error.message").value(message));
    mvc.perform(get(root + "/value_limit"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.properties.key").value(atLimit));
  }

  @Test
  void sparseEditsCountOnlyPropertiesInTheResult() throws Exception {
    String root = "/v1/foo/namespaces";
    String edits = root + "/count_limit/properties";
    Map<String, String> properties =
        IntStream.range(0, 100).boxed().collect(Collectors.toMap(Object::toString, key -> "v"));
    postJson(root, Map.of("namespace", List.of("count_limit"), "properties", properties))
        .andExpect(status().isOk());
    postJson(edits, Map.of("updates", Map.of("extra", "v"), "removals", List.of("absent")))
        .andExpect(status().isBadRequest())
        .andExpect(
            jsonPath("$.error.message").value("A namespace may contain at most 100 properties"));
    mvc.perform(get(root + "/count_limit"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.properties").value(properties));
    postJson(
            edits,
            Map.of("updates", Map.of("extra", "new", "1", "changed"), "removals", List.of("0")))
        .andExpect(status().isOk());
    mvc.perform(get(root + "/count_limit"))
        .andExpect(status().isOk())
        .andExpect(jsonPath("$.properties.extra").value("new"))
        .andExpect(jsonPath("$.properties['1']").value("changed"))
        .andExpect(jsonPath("$.properties['0']").doesNotExist());
  }

  private ResultActions postJson(String route, Map<String, ?> body) throws Exception {
    return mvc.perform(
        post(route)
            .contentType(MediaType.APPLICATION_JSON)
            .content(new ObjectMapper().writeValueAsBytes(body)));
  }

  @Test
  void staleReplacementReturnsConflictWithoutOverwritingConcurrentChange() throws Exception {
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"namespace\":[\"conflict\"],\"properties\":{\"keep\":\"one\"}}"))
        .andExpect(status().isOk());
    doAnswer(
            invocation -> {
              NamespaceMetadata original = (NamespaceMetadata) invocation.callRealMethod();
              namespaceStorage.updateNamespace(
                  "conflict",
                  NamespaceMetadata.builder()
                      .namespaceUuid(original.getNamespaceUuid())
                      .namespaceName(original.getNamespaceName())
                      .revision(original.getRevision())
                      .properties(Map.of("keep", "one", "concurrent", "two"))
                      .build());
              return original;
            })
        .when(namespaceStorage)
        .getNamespace("conflict");
    mvc.perform(
            post("/v1/foo/namespaces/conflict/properties")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"updates\":{\"attempted\":\"three\"}}"))
        .andExpect(status().isConflict())
        .andExpect(jsonPath("$.error.type").value("CommitFailedException"));
    verify(namespaceStorage, times(1)).getNamespace("conflict");
    verify(namespaceStorage, times(2)).updateNamespace(eq("conflict"), any());
    String properties =
        new JdbcTemplate(dataSource)
            .queryForObject(
                "SELECT properties FROM catalog_namespaces WHERE namespace_name = 'conflict'",
                String.class);
    assertEquals(
        Map.of("keep", "one", "concurrent", "two"),
        new com.fasterxml.jackson.databind.ObjectMapper().readValue(properties, Map.class));
  }

  @ParameterizedTest
  @ValueSource(strings = {"create", "update", "drop"})
  void deniedMutationsPreserveStoredMetadata(String operation) throws Exception {
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content(
                    "{\"namespace\":[\"denied_" + operation + "\"],\"properties\":{\"a\":\"1\"}}"))
        .andExpect(status().isOk());
    JdbcTemplate database = new JdbcTemplate(dataSource);
    Map<String, Object> before =
        database.queryForMap(
            "SELECT * FROM catalog_namespaces WHERE namespace_name = ?", "denied_" + operation);
    when(authorizationHandler.checkAccessDecision(
            anyString(), any(DatabaseDto.class), eq(Privileges.SYSTEM_ADMIN)))
        .thenReturn(false);
    Map<String, MockHttpServletRequestBuilder> requests =
        Map.of(
            "create",
                post("/v1/foo/namespaces")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("{\"namespace\":[\"new_denied\"]}"),
            "update",
                post("/v1/foo/namespaces/denied_update/properties")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content("{\"updates\":{\"a\":\"2\"}}"),
            "drop", delete("/v1/foo/namespaces/denied_drop"));
    mvc.perform(requests.get(operation)).andExpect(status().isForbidden());
    assertEquals(
        before,
        database.queryForMap(
            "SELECT * FROM catalog_namespaces WHERE namespace_name = ?", "denied_" + operation));
    assertEquals(
        0,
        database.queryForObject(
            "SELECT COUNT(*) FROM catalog_namespaces WHERE namespace_name = 'new_denied'",
            Integer.class));
  }

  @Test
  void dropMetadataLeavesExistingTableRow() throws Exception {
    String namespace = "table_remains";
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"namespace\":[\"" + namespace + "\"]}"))
        .andExpect(status().isOk());
    JdbcTemplate database = new JdbcTemplate(dataSource);
    database.update(
        "INSERT INTO user_table_row (database_id, table_id, version, metadata_location, entity_type)"
            + " VALUES (?, 'foo', 0, 'file:///unread-metadata', 'TABLE')",
        namespace);
    mvc.perform(delete("/v1/foo/namespaces/" + namespace)).andExpect(status().isNoContent());
    mvc.perform(get("/v1/foo/namespaces/" + namespace)).andExpect(status().isNotFound());
    assertEquals(
        1,
        database.queryForObject(
            "SELECT COUNT(*) FROM user_table_row WHERE database_id = ?", Integer.class, namespace));
  }

  @Test
  void legacyDatabaseWithTablesButWithoutMetadataIsMissing() throws Exception {
    JdbcTemplate database = new JdbcTemplate(dataSource);
    database.update(
        "INSERT INTO user_table_row (database_id, table_id, version) VALUES ('legacy', 'foo', 0)");
    mvc.perform(delete("/v1/foo/namespaces/legacy")).andExpect(status().isNotFound());
    assertEquals(
        1,
        database.queryForObject(
            "SELECT COUNT(*) FROM user_table_row WHERE database_id = 'legacy'", Integer.class));
  }

  @Test
  void storageFailureIsSanitizedThroughBothHttpAdapters() throws Exception {
    doThrow(new RuntimeException("internal foo", new IllegalStateException("internal bar")))
        .when(namespaceStorage)
        .createNamespace(eq("foo"), anyMap());
    mvc.perform(
            post("/v1/foo/namespaces")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"namespace\":[\"foo\"]}"))
        .andExpect(status().isInternalServerError())
        .andExpect(jsonPath("$.error.code").value(500))
        .andExpect(jsonPath("$.error.type").value("RESTException"))
        .andExpect(jsonPath("$.error.message").value("Namespace operation failed"));
  }
}
