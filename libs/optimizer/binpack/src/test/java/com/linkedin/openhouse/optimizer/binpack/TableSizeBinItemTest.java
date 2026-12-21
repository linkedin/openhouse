package com.linkedin.openhouse.optimizer.binpack;

import static org.assertj.core.api.Assertions.assertThat;

import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TableSizeBinItemTest {
  private static final long TERABYTE = 1_000_000_000_000L;
  private static final long CAP = 10 * TERABYTE;

  private final List<TableOperationDto> operations = new ArrayList<>();
  private final Map<String, TableStatsDto> statsByTableUuid = new HashMap<>();

  @Test
  void smallTablesShareJobsUpToTheCap() {
    table("a", 4 * TERABYTE);
    table("b", 4 * TERABYTE);
    table("c", 3 * TERABYTE);

    assertThat(packedTables()).containsExactlyInAnyOrder(List.of("db.a", "db.b"), List.of("db.c"));
  }

  @Test
  void tableAtTheCapRunsAloneEvenBesideEmptyTables() {
    table("full", CAP);
    table("empty", 0L);

    assertThat(packedTables()).containsExactlyInAnyOrder(List.of("db.full"), List.of("db.empty"));
  }

  @Test
  void tableAboveTheCapOrOfUnknownSizeRunsAlone() {
    table("huge", 15 * TERABYTE);
    table("unknown", null);
    table("small", 1L);

    assertThat(packedTables())
        .containsExactlyInAnyOrder(List.of("db.huge"), List.of("db.unknown"), List.of("db.small"));
  }

  private void table(String name, Long sizeBytes) {
    operations.add(
        TableOperationDto.builder()
            .id("op-" + name)
            .tableUuid(name)
            .databaseName("db")
            .tableName(name)
            .operationType(OperationTypeDto.SNAPSHOT_EXPIRATION)
            .build());
    statsByTableUuid.put(
        name,
        TableStatsDto.builder()
            .tableUuid(name)
            .snapshot(TableStatsDto.SnapshotMetrics.builder().tableSizeBytes(sizeBytes).build())
            .build());
  }

  private List<List<String>> packedTables() {
    return FirstFitDecreasingBinPacker.<TableSizeBinItem>builder()
        .binItemSupplier(() -> new TableSizeBinItem(CAP)).maxWeightPerBin(CAP).maxItemsPerBin(50)
        .build().pack(operations, statsByTableUuid).stream()
        .map(
            bin ->
                bin.stream().map(BinItem::getFullyQualifiedTableName).collect(Collectors.toList()))
        .collect(Collectors.toList());
  }
}
