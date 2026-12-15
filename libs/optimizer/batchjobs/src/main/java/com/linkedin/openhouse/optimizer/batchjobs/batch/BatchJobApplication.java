package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;

/**
 * Starts a batch job app and exits with its exit code. The app runs without a web server or banner,
 * and gets overrides for a run-once job: no schema/data init scripts, a small pool, READ COMMITTED,
 * and a JDBC query timeout, {@code <prefix>.query-timeout-ms} (60000 by default), shared by all the
 * app's jobs. The overrides sit right after the system properties, so they outrank the app's {@code
 * application.properties}, its mounted config file and environment variables, while a {@code -D}
 * flag or a command line argument still wins.
 */
public final class BatchJobApplication {

  static final String OVERRIDES_PROPERTY_SOURCE_NAME = "batchJobOverrides";

  private BatchJobApplication() {}

  /**
   * Runs {@code appClass} and calls {@link System#exit}.
   *
   * @param appClass the job's {@code @SpringBootApplication} class
   * @param propertyPrefix the app's property prefix, e.g. {@code metadata-cleanup}
   * @param args command line arguments
   */
  public static void run(Class<?> appClass, String propertyPrefix, String[] args) {
    System.exit(SpringApplication.exit(builder(appClass, propertyPrefix).run(args)));
  }

  static SpringApplicationBuilder builder(Class<?> appClass, String propertyPrefix) {
    return new SpringApplicationBuilder(appClass)
        .web(WebApplicationType.NONE)
        .bannerMode(Banner.Mode.OFF)
        .initializers(
            context -> {
              MutablePropertySources sources = context.getEnvironment().getPropertySources();
              MapPropertySource overrides =
                  new MapPropertySource(OVERRIDES_PROPERTY_SOURCE_NAME, overrides(propertyPrefix));
              if (sources.contains(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME)) {
                sources.addAfter(
                    StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME, overrides);
              } else {
                sources.addFirst(overrides);
              }
            });
  }

  private static Map<String, Object> overrides(String propertyPrefix) {
    Map<String, Object> props = new HashMap<>();
    props.put("spring.sql.init.mode", "never");
    props.put("spring.datasource.hikari.maximum-pool-size", "2");
    props.put("spring.datasource.hikari.transaction-isolation", "TRANSACTION_READ_COMMITTED");
    props.put(
        "spring.jdbc.template.query-timeout", "${" + propertyPrefix + ".query-timeout-ms:60000}ms");
    return props;
  }
}
