package com.linkedin.openhouse.optimizer.batchjobs.batch;

import lombok.Value;

/** Outcome of a {@link KeysetBatchLoop} run. */
@Value
public class BatchResult {
  /** Rows selected; in dry run, the rows that would have been processed. */
  long matched;

  /** Rows changed by the batches, e.g. deleted or inserted; always 0 in dry run. */
  long processed;

  int batches;

  /** True when no rows were left; false when a per-run limit stopped the run. */
  boolean completed;
}
