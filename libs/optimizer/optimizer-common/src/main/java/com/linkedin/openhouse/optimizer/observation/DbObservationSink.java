package com.linkedin.openhouse.optimizer.observation;

import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import java.util.List;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.transaction.annotation.Transactional;

/**
 * {@link ObservationSink} that upserts the latest value per {@code (table_uuid, operation_type,
 * metric)} into the {@code table_observations} table in the optimizer database.
 */
@Slf4j
@RequiredArgsConstructor
public class DbObservationSink implements ObservationSink {

  private final TableObservationsRepository observationsRepository;

  @Override
  @Transactional
  public void publish(List<TableObservationDto> observations) {
    List<TableObservationsRow> rows =
        observations.stream()
            .filter(o -> !ObservationMetrics.isRunMetric(o.getMetric()))
            .map(TableObservationDto::toRow)
            .collect(Collectors.toList());
    if (!rows.isEmpty()) {
      observationsRepository.saveAll(rows);
    }
  }

  @Override
  @Transactional
  public void deleteTable(String tableUuid) {
    int deleted = observationsRepository.deleteByTableUuid(tableUuid);
    if (deleted > 0) {
      log.debug("Deleted {} observation row(s) for dropped tableUuid={}", deleted, tableUuid);
    }
  }
}
