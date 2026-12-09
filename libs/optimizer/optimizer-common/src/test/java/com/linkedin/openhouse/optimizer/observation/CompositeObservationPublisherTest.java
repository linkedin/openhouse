package com.linkedin.openhouse.optimizer.observation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.linkedin.openhouse.optimizer.db.TableObservationsRow;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableObservationDto;
import com.linkedin.openhouse.optimizer.repository.TableObservationsRepository;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class CompositeObservationPublisherTest {

  private static TableObservationDto sampleObservation() {
    return TableObservationDto.builder()
        .tableUuid("uuid-1")
        .databaseName("db1")
        .tableName("tbl1")
        .scope(OperationTypeDto.ORPHAN_FILES_DELETION.name())
        .observedAt(Instant.parse("2026-12-08T00:00:00Z"))
        .metric(ObservationMetrics.DUE_AT)
        .value(null)
        .unit(ObservationMetrics.UNIT_EPOCH_MS)
        .jobId("job-1")
        .build();
  }

  @Test
  void publish_fansOutToAllSinks() {
    List<TableObservationDto> dbReceived = new ArrayList<>();
    List<TableObservationDto> kafkaReceived = new ArrayList<>();
    ObservationSink dbSink = dbReceived::addAll;
    ObservationSink kafkaSink = kafkaReceived::addAll;

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(dbSink, kafkaSink));
    TableObservationDto obs = sampleObservation();

    publisher.publish(List.of(obs));

    assertThat(dbReceived).containsExactly(obs);
    assertThat(kafkaReceived).containsExactly(obs);
  }

  @Test
  void publish_isolatesFailingSink() {
    ObservationSink failingSink = mock(ObservationSink.class);
    ObservationSink healthySink = mock(ObservationSink.class);
    List<TableObservationDto> batch = List.of(sampleObservation());
    doThrow(new RuntimeException("kafka down")).when(failingSink).publish(batch);

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(failingSink, healthySink));

    publisher.publish(batch);

    verify(failingSink).publish(batch);
    verify(healthySink).publish(batch);
  }

  @Test
  void publish_emptyOrNull_noOp() {
    ObservationSink sink = mock(ObservationSink.class);
    CompositeObservationPublisher publisher = new CompositeObservationPublisher(List.of(sink));

    publisher.publish(null);
    publisher.publish(Collections.emptyList());

    verifyNoInteractions(sink);
  }

  @Test
  void deleteTable_fansOutAndIsolatesFailures() {
    ObservationSink failingSink = mock(ObservationSink.class);
    ObservationSink healthySink = mock(ObservationSink.class);
    doThrow(new RuntimeException("db timeout")).when(failingSink).deleteTable("uuid-1");

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(failingSink, healthySink));

    publisher.deleteTable("uuid-1");

    verify(failingSink).deleteTable("uuid-1");
    verify(healthySink).deleteTable("uuid-1");
  }

  @Test
  @SuppressWarnings("unchecked")
  void dbSink_skipsRunMetricsWhileAppendOnlySinkReceivesAll() {
    TableObservationsRepository repo = mock(TableObservationsRepository.class);
    DbObservationSink dbSink = new DbObservationSink(repo);
    List<TableObservationDto> kafkaReceived = new ArrayList<>();
    ObservationSink kafkaSink = kafkaReceived::addAll;

    CompositeObservationPublisher publisher =
        new CompositeObservationPublisher(List.of(dbSink, kafkaSink));
    TableObservationDto stateObs = sampleObservation();
    TableObservationDto runObs =
        stateObs
            .toBuilder()
            .metric(ObservationMetrics.RUN_METRIC_PREFIX + "est_mb_sec")
            .value(1234.0)
            .unit(ObservationMetrics.UNIT_MB_SEC)
            .build();

    publisher.publish(List.of(stateObs, runObs));

    verify(repo).saveAll(List.<TableObservationsRow>of(stateObs.toRow()));
    assertThat(kafkaReceived).containsExactly(stateObs, runObs);
  }

  @Test
  void dbSink_onlyRunMetrics_skipsRepositoryWrite() {
    TableObservationsRepository repo = mock(TableObservationsRepository.class);
    DbObservationSink dbSink = new DbObservationSink(repo);
    TableObservationDto runObs =
        sampleObservation()
            .toBuilder()
            .metric(ObservationMetrics.RUN_METRIC_PREFIX + "wall_time_ms")
            .value(500.0)
            .unit(ObservationMetrics.UNIT_MS)
            .build();

    dbSink.publish(List.of(runObs));

    verifyNoInteractions(repo);
  }
}
