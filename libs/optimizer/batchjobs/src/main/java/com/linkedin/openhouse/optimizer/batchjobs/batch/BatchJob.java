package com.linkedin.openhouse.optimizer.batchjobs.batch;

/**
 * A run-once batch job over the OpenHouse metadata tables, e.g. one cleanup of the metadata-cleanup
 * app. {@link BatchJobRunner} runs every {@code BatchJob} bean of the app when it starts; a job is
 * usually enabled by a property, so an app (one per Kubernetes CronJob and PKI identity) can hold
 * several jobs and run only the enabled ones.
 */
public interface BatchJob {

  /** Name used in logs, e.g. {@code job_row cleanup}. */
  String name();

  /** Runs the job once; throws on failure, which makes the app exit with 1. */
  BatchResult run() throws InterruptedException;
}
