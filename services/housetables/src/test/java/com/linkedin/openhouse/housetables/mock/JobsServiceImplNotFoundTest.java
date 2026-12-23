package com.linkedin.openhouse.housetables.mock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import com.linkedin.openhouse.common.exception.NoSuchEntityException;
import com.linkedin.openhouse.housetables.model.JobRow;
import com.linkedin.openhouse.housetables.model.JobRowPrimaryKey;
import com.linkedin.openhouse.housetables.repository.HtsRepository;
import com.linkedin.openhouse.housetables.services.JobsServiceImpl;
import org.apache.iceberg.exceptions.NotFoundException;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class JobsServiceImplNotFoundTest {

  @Test
  @SuppressWarnings("unchecked")
  void deleteJobTranslatesIcebergNotFoundToNoSuchEntityException() {
    HtsRepository<JobRow, JobRowPrimaryKey> repository = mock(HtsRepository.class);
    JobsServiceImpl jobsService = new JobsServiceImpl();
    ReflectionTestUtils.setField(jobsService, "htsRepository", repository);

    JobRowPrimaryKey key = JobRowPrimaryKey.builder().jobId("job-404").build();
    doReturn(true).when(repository).existsById(key);
    doThrow(new NotFoundException("missing")).when(repository).deleteById(key);

    NoSuchEntityException exception =
        assertThrows(NoSuchEntityException.class, () -> jobsService.deleteJob("job-404"));
    assertEquals("job job-404 cannot be found", exception.getMessage());
  }
}
