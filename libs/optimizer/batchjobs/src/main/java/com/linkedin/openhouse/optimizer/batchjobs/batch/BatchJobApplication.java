package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.SpringApplication;

/**
 * Starts a batch job app and exits with its exit code. It applies overrides for a run-once job: no
 * web server, no schema/data init scripts, a small pool, READ COMMITTED, and a JDBC query timeout,
 * {@code <prefix>.query-timeout-ms} (60000 by default), shared by all the app's jobs. They are
 * system properties so they outrank the app's {@code application.properties} and its mounted config
 * file; a {@code -D} flag on the command line wins.
 */
public final class BatchJobApplication {

  private BatchJobApplication() {}

  /**
   * Runs {@code appClass} and calls {@link System#exit}.
   *
   * @param appClass the job's {@code @SpringBootApplication} class
   * @param propertyPrefix the app's property prefix, e.g. {@code metadata-cleanup}
   * @param args command line arguments
   */
  public static void run(Class<?> appClass, String propertyPrefix, String[] args) {
    overrides(propertyPrefix)
        .forEach(
            (key, value) -> {
              if (System.getProperty(key) == null) {
                System.setProperty(key, value);
              }
            });
    System.exit(SpringApplication.exit(SpringApplication.run(appClass, args)));
  }

  static Map<String, String> overrides(String propertyPrefix) {
    Map<String, String> props = new HashMap<>();
    props.put("spring.main.web-application-type", "none");
    props.put("spring.main.banner-mode", "off");
    props.put("spring.sql.init.mode", "never");
    props.put("spring.datasource.hikari.maximum-pool-size", "2");
    props.put("spring.datasource.hikari.transaction-isolation", "TRANSACTION_READ_COMMITTED");
    props.put(
        "spring.jdbc.template.query-timeout", "${" + propertyPrefix + ".query-timeout-ms:60000}ms");
    return props;
  }
}
