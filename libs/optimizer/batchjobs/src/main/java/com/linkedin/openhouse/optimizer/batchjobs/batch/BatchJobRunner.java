package com.linkedin.openhouse.optimizer.batchjobs.batch;

import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;

/**
 * Runs the app's enabled {@link BatchJob}s once at startup, one after another, and reports the exit
 * code: 0 if every job succeeded, 1 otherwise. A failed job does not stop the jobs after it.
 * Registered by {@link BatchJobConfiguration}.
 */
@Slf4j
public class BatchJobRunner implements CommandLineRunner, ExitCodeGenerator {

  private final List<BatchJob> jobs;
  private int exitCode = 1;

  public BatchJobRunner(List<BatchJob> jobs) {
    this.jobs = jobs;
  }

  @Override
  public void run(String... args) {
    if (jobs.isEmpty()) {
      log.warn("No batch job is enabled");
    }
    boolean failed = false;
    for (BatchJob job : jobs) {
      try {
        job.run();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.error("{} interrupted", job.name(), e);
        failed = true;
        break;
      } catch (RuntimeException e) {
        log.error("{} failed", job.name(), e);
        failed = true;
      }
    }
    exitCode = failed ? 1 : 0;
  }

  @Override
  public int getExitCode() {
    return exitCode;
  }
}
