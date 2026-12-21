package com.linkedin.openhouse.optimizer.repository;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.db.SnapshotExpirationRow;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest
@TestPropertySource(locations = "classpath:optimizer-mysql-testcontainers.properties")
@Transactional
class SnapshotExpirationRepositoryTest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  @Autowired SnapshotExpirationRepository repository;

  @Test
  void findDueReturnsRemovableAndPassedDueTimesInUuidPages() {
    repository.save(row("uuid-a", NOW.minus(1, ChronoUnit.HOURS), null));
    repository.save(row("uuid-b", null, NOW.minus(1, ChronoUnit.MINUTES)));
    repository.save(row("uuid-c", null, NOW.plus(1, ChronoUnit.HOURS)));
    repository.save(row("uuid-d", null, null));
    repository.save(row("uuid-e", NOW.minus(2, ChronoUnit.HOURS), null));

    List<String> firstPage = uuids(repository.findDue(NOW, "", PageRequest.of(0, 2)));
    List<String> secondPage = uuids(repository.findDue(NOW, "uuid-b", PageRequest.of(0, 2)));

    assertThat(firstPage).containsExactly("uuid-a", "uuid-b");
    assertThat(secondPage).containsExactly("uuid-e");
  }

  private static List<String> uuids(List<SnapshotExpirationRow> rows) {
    return rows.stream().map(SnapshotExpirationRow::getTableUuid).collect(Collectors.toList());
  }

  private static SnapshotExpirationRow row(
      String tableUuid, Instant expirableSince, Instant nextDueAt) {
    return SnapshotExpirationRow.builder()
        .tableUuid(tableUuid)
        .databaseName("db1")
        .tableName(tableUuid)
        .metadataUpdatedAt(NOW)
        .assessedAt(NOW)
        .expirableSince(expirableSince)
        .nextDueAt(nextDueAt)
        .build();
  }
}
