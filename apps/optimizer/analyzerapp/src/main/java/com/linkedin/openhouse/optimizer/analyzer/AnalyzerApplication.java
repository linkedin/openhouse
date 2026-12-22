package com.linkedin.openhouse.optimizer.analyzer;

import java.time.Instant;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

/**
 * Entry point for the Optimizer Analyzer application — the scheduled (k8s CronJob) execution mode
 * that runs a full-database scan across all registered analyzers. The complementary commit-driven
 * mode runs inside the Optimizer Service (per-table, triggered on stats upsert) and does not go
 * through this app.
 *
 * <p>Spring Batch–style, mirroring {@code SchedulerApplication} implements {@link
 * CommandLineRunner} so the work runs after context startup, and {@link ExitCodeGenerator} so the
 * JVM exit code reflects batch outcome. {@code SpringApplication.exit(...)} closes the context
 * (triggers {@code @PreDestroy} hooks, drains the JPA pool, etc.) so the CronJob pod terminates
 * cleanly with a status reflecting reality.
 *
 * <p>{@code analyzer.pass} selects the work. {@code FULL} (the default) issues a single
 * empty-filter {@link AnalyzeRequest} ("analyze everything enabled"), so the runner resolves the
 * database set once and iterates all analyzers internally. {@code SNAPSHOT_EXPIRATION_DUE}
 * evaluates only the tables whose snapshot expiration work is due; it runs far more often than the
 * full scan, as its own CronJob. Any failure surfaces as a non-zero exit code after the context
 * shuts down cleanly.
 */
@Slf4j
@SpringBootApplication
@EntityScan(basePackages = "com.linkedin.openhouse.optimizer.db")
@EnableJpaRepositories(basePackages = "com.linkedin.openhouse.optimizer.repository")
public class AnalyzerApplication implements CommandLineRunner, ExitCodeGenerator {

  /** The work one invocation performs. */
  public enum Pass {
    FULL,
    SNAPSHOT_EXPIRATION_DUE
  }

  private final AnalyzerRunner runner;
  private final ObjectProvider<SnapshotExpirationDueRunner> snapshotExpirationDueRunner;
  private final Pass pass;
  private int exitCode = 0;

  @Autowired
  public AnalyzerApplication(
      AnalyzerRunner runner,
      ObjectProvider<SnapshotExpirationDueRunner> snapshotExpirationDueRunner,
      @Value("${analyzer.pass:FULL}") Pass pass) {
    this.runner = runner;
    this.snapshotExpirationDueRunner = snapshotExpirationDueRunner;
    this.pass = pass;
  }

  public static void main(String[] args) {
    System.exit(SpringApplication.exit(SpringApplication.run(AnalyzerApplication.class, args)));
  }

  /**
   * Runs the configured pass once per process invocation. {@code FULL} issues an empty {@link
   * AnalyzeRequest}, the "analyze everything enabled" filter; the runner selects the analyzers and
   * iterates databases internally. {@code SNAPSHOT_EXPIRATION_DUE} needs snapshot expiration
   * enabled; without it the pass logs the configuration error and exits non-zero. A failure is
   * logged and sets a non-zero exit code that surfaces after the context is shut down cleanly via
   * {@link #getExitCode()}.
   */
  @Override
  public void run(String... args) {
    log.info("Analyzer starting; pass {}", pass);
    try {
      if (pass == Pass.SNAPSHOT_EXPIRATION_DUE) {
        Optional<SnapshotExpirationDueRunner> dueRunner =
            Optional.ofNullable(snapshotExpirationDueRunner.getIfAvailable());
        if (dueRunner.isEmpty()) {
          log.error(
              "analyzer.pass=SNAPSHOT_EXPIRATION_DUE requires"
                  + " analyzer.snapshot-expiration.enabled=true");
          exitCode = 1;
          return;
        }
        dueRunner.get().run(Instant.now());
      } else {
        runner.analyze(AnalyzeRequest.builder().build());
      }
      log.info("Analyzer completed successfully");
    } catch (Exception e) {
      log.error("Analyzer failed", e);
      exitCode = 1;
    }
  }

  @Override
  public int getExitCode() {
    return exitCode;
  }
}
