package com.linkedin.openhouse.optimizer.scheduler;

import java.time.Instant;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

/**
 * Entry point for the Optimizer Scheduler application.
 *
 * <p>Spring Batch–style: implements {@link CommandLineRunner} so the work runs after context
 * startup, and {@link ExitCodeGenerator} so the JVM exit code reflects batch outcome. {@code
 * SpringApplication.exit(...)} closes the context (triggers {@code @PreDestroy} hooks, drains the
 * JPA pool, etc.) so the k8s CronJob pod terminates cleanly with a status reflecting reality.
 *
 * <p>{@code scheduler.pass} selects the work. {@code SCHEDULE} (the default) schedules every
 * registered operation type. {@code SNAPSHOT_EXPIRATION_RECONCILIATION} launches the daily snapshot
 * expiration reconciliation, as its own daily CronJob; a database whose job was not accepted fails
 * the run.
 */
@Slf4j
@SpringBootApplication
@EntityScan(basePackages = "com.linkedin.openhouse.optimizer.db")
@EnableJpaRepositories(basePackages = "com.linkedin.openhouse.optimizer.repository")
public class SchedulerApplication implements CommandLineRunner, ExitCodeGenerator {

  /** The work one invocation performs. */
  public enum SchedulerPass {
    SCHEDULE,
    SNAPSHOT_EXPIRATION_RECONCILIATION
  }

  private final SchedulerRunner runner;
  private final SnapshotExpirationReconciliationLauncher reconciliationLauncher;
  private final SchedulerPass pass;
  private int exitCode = 0;

  @Autowired
  public SchedulerApplication(
      SchedulerRunner runner,
      SnapshotExpirationReconciliationLauncher reconciliationLauncher,
      @Value("${scheduler.pass:SCHEDULE}") SchedulerPass pass) {
    this.runner = runner;
    this.reconciliationLauncher = reconciliationLauncher;
    this.pass = pass;
  }

  public static void main(String[] args) {
    System.exit(SpringApplication.exit(SpringApplication.run(SchedulerApplication.class, args)));
  }

  /**
   * Runs the scheduler once per registered operation type per process invocation. Any thrown
   * exception is logged and surfaces as a non-zero exit code via {@link #getExitCode()} after the
   * context is shut down cleanly.
   */
  @Override
  public void run(String... args) {
    try {
      if (pass == SchedulerPass.SNAPSHOT_EXPIRATION_RECONCILIATION) {
        if (!reconciliationLauncher.launch(Instant.now()).isEmpty()) {
          exitCode = 1;
        }
        return;
      }
      log.info("Scheduler starting; operation types: {}", runner.getRegisteredOperationTypes());
      runner.getRegisteredOperationTypes().forEach(runner::schedule);
      log.info("Scheduler completed successfully");
    } catch (Exception e) {
      log.error("Scheduler failed", e);
      exitCode = 1;
    }
  }

  @Override
  public int getExitCode() {
    return exitCode;
  }
}
