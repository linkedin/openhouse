package com.linkedin.openhouse.optimizer.binpack;

import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import java.util.Optional;
import lombok.Getter;
import lombok.ToString;

/**
 * {@link BinItem} weighted by the table's current data size in bytes, for a packer whose {@code
 * maxWeightPerBin} is {@code maxBytesPerBin}.
 *
 * <p>A table at or above {@code maxBytesPerBin}, or whose size is unknown, weighs exactly the cap,
 * and every other table weighs at least one byte. With first-fit packing that keeps such a table in
 * a job of its own: nothing fits beside a full bin, and the table fits only in an empty one.
 *
 * <p>Construction: pass {@code () -> new TableSizeBinItem(maxBytesPerBin)} as the packer's {@code
 * Supplier<T>}; the packer calls {@link #fromOpAndStats} on each empty instance.
 */
@Getter
@ToString
public class TableSizeBinItem implements BinItem {

  private final long maxBytesPerBin;
  private final String fullyQualifiedTableName;
  private final String operationId;
  private final long weight;

  /** Empty instance: call {@link #fromOpAndStats} on it to get a populated one. */
  public TableSizeBinItem(long maxBytesPerBin) {
    this(maxBytesPerBin, "", "", 0L);
  }

  private TableSizeBinItem(
      long maxBytesPerBin, String fullyQualifiedTableName, String operationId, long weight) {
    this.maxBytesPerBin = maxBytesPerBin;
    this.fullyQualifiedTableName = fullyQualifiedTableName;
    this.operationId = operationId;
    this.weight = weight;
  }

  @Override
  public BinItem fromOpAndStats(TableOperationDto op, TableStatsDto stats) {
    long weight =
        tableSizeBytes(stats)
            .map(size -> Math.min(Math.max(1L, size), maxBytesPerBin))
            .orElse(maxBytesPerBin);
    return new TableSizeBinItem(
        maxBytesPerBin, op.getDatabaseName() + "." + op.getTableName(), op.getId(), weight);
  }

  private static Optional<Long> tableSizeBytes(TableStatsDto stats) {
    return Optional.ofNullable(stats)
        .map(TableStatsDto::getSnapshot)
        .map(TableStatsDto.SnapshotMetrics::getTableSizeBytes);
  }
}
