package com.linkedin.openhouse.optimizer.batchjobs.batch;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

public class BatchJobRunnerTest {

  private static BatchJob job(String name, boolean fail, List<String> ran) {
    return new BatchJob() {
      @Override
      public String name() {
        return name;
      }

      @Override
      public BatchResult run() {
        ran.add(name);
        if (fail) {
          throw new IllegalStateException("boom");
        }
        return new BatchResult(0, 0, 0, true);
      }
    };
  }

  @Test
  public void testExitCodeReflectsJobOutcomes() {
    List<String> ran = new ArrayList<>();
    BatchJobRunner ok =
        new BatchJobRunner(Arrays.asList(job("a", false, ran), job("b", false, ran)));
    ok.run();
    assertEquals(0, ok.getExitCode());
    assertEquals(Arrays.asList("a", "b"), ran);

    ran.clear();
    BatchJobRunner failed =
        new BatchJobRunner(Arrays.asList(job("a", true, ran), job("b", false, ran)));
    failed.run();
    assertEquals(1, failed.getExitCode());
    assertEquals(Arrays.asList("a", "b"), ran);

    BatchJobRunner none = new BatchJobRunner(Collections.emptyList());
    none.run();
    assertEquals(0, none.getExitCode());
  }
}
