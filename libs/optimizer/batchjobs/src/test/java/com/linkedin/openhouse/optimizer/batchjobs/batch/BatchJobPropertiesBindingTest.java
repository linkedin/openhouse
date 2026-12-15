package com.linkedin.openhouse.optimizer.batchjobs.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * Binds the shared batch settings the way a CronJob does: from the mounted config file passed as
 * {@code --spring.config.additional-location} and from environment variables.
 */
public class BatchJobPropertiesBindingTest {

  @ConfigurationProperties(prefix = "test-app.test-job")
  public static class TestJobProperties extends BatchJobProperties {}

  @Configuration
  @EnableConfigurationProperties(TestJobProperties.class)
  static class TestApp {}

  @TempDir Path tempDir;

  private ConfigurableApplicationContext start(String configFileYaml, Map<String, Object> env)
      throws IOException {
    Path configFile = tempDir.resolve("test-app.yaml");
    Files.write(configFile, configFileYaml.getBytes(StandardCharsets.UTF_8));
    StandardEnvironment environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .replace(
            StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
            new SystemEnvironmentPropertySource(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, env));
    return BatchJobApplication.builder(TestApp.class, "test-app")
        .environment(environment)
        .run("--spring.config.additional-location=file:" + configFile);
  }

  @Test
  public void testDefaultsWhenUnset() throws IOException {
    try (ConfigurableApplicationContext context =
        start("unrelated: true\n", Collections.emptyMap())) {
      TestJobProperties props = context.getBean(TestJobProperties.class);
      assertEquals(new BatchJobProperties(), copyOf(props));
      assertEquals(
          "60000ms", context.getEnvironment().getProperty("spring.jdbc.template.query-timeout"));
    }
  }

  @Test
  public void testBindsFromConfigFileAndEnvironmentWithEnvironmentWinning() throws IOException {
    String yaml =
        "test-app:\n"
            + "  test-job:\n"
            + "    dry-run: false\n"
            + "    batch-size: 500\n"
            + "    max-rows-per-run: 2000\n"
            + "    sleep-between-batches: 5\n"
            + "spring.datasource.hikari.maximum-pool-size: 10\n";
    Map<String, Object> env = new HashMap<>();
    env.put("TEST_APP_TEST_JOB_BATCH_SIZE", "200");
    env.put("TEST_APP_TEST_JOB_MAX_RUNTIME", "10");
    env.put("TEST_APP_QUERY_TIMEOUT_MS", "5000");
    try (ConfigurableApplicationContext context = start(yaml, env)) {
      TestJobProperties props = context.getBean(TestJobProperties.class);
      assertFalse(props.isDryRun());
      assertEquals(200, props.getBatchSize());
      assertEquals(2000L, props.getMaxRowsPerRun());
      assertEquals(Duration.ofMillis(5), props.getSleepBetweenBatches());
      assertEquals(Duration.ofMinutes(10), props.getMaxRuntime());
      assertEquals(
          "5000ms", context.getEnvironment().getProperty("spring.jdbc.template.query-timeout"));
      // The batch job overrides win over the config file.
      assertEquals(
          "2", context.getEnvironment().getProperty("spring.datasource.hikari.maximum-pool-size"));
    }
  }

  @Test
  public void testDryRunFromEnvironmentOnly() throws IOException {
    try (ConfigurableApplicationContext context =
        start(
            "test-app:\n  test-job:\n    dry-run: false\n",
            Collections.singletonMap("TEST_APP_TEST_JOB_DRY_RUN", "true"))) {
      assertTrue(context.getBean(TestJobProperties.class).isDryRun());
    }
  }

  @Test
  public void testOutOfRangeSettingsFailAtStartup() {
    for (String setting :
        new String[] {"batch-size: 20000", "max-rows-per-run: 0", "max-runtime: 30s"}) {
      Exception e =
          assertThrows(
              Exception.class,
              () -> start("test-app:\n  test-job:\n    " + setting + "\n", Collections.emptyMap()),
              setting);
      assertInstanceOf(BindValidationException.class, NestedExceptionUtils.getMostSpecificCause(e));
    }
  }

  private static BatchJobProperties copyOf(BatchJobProperties props) {
    BatchJobProperties copy = new BatchJobProperties();
    copy.setDryRun(props.isDryRun());
    copy.setBatchSize(props.getBatchSize());
    copy.setMaxRowsPerRun(props.getMaxRowsPerRun());
    copy.setSleepBetweenBatches(props.getSleepBetweenBatches());
    copy.setMaxRuntime(props.getMaxRuntime());
    return copy;
  }
}
