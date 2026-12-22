package com.linkedin.openhouse.optimizer.expiration;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.NonNull;
import lombok.Value;

/**
 * Whether a table has snapshot expiration work, read from its snapshot list.
 *
 * <p>Work exists only where expiration makes deleted data unreachable. A retained snapshot is
 * <i>exposing</i> when it can still see data that a later commit removed: a later commit on its
 * line removed rows, or a later table replace reset the table. Time travel to an exposing snapshot
 * reaches deleted data. A table that only appends, or only compacts, has no exposing snapshot and
 * never has work, however many snapshots it keeps.
 *
 * <p>Each exposing snapshot has the moment that the snapshot expiration job first removes it, if
 * the table does not change. The assessment keeps two of those moments:
 *
 * <ul>
 *   <li>{@link #expirableSince}: the earliest moment that has passed. The table is due; the
 *       deadline for expiring it counts from here.
 *   <li>{@link #nextDueAt}: the earliest moment still to come. Empty when no exposing snapshot
 *       becomes removable without a new commit.
 * </ul>
 *
 * <p>The moments follow the job, which runs Iceberg's snapshot removal in two phases. A branch or
 * tag other than {@code main} is dropped once its snapshot is older than its age limit; until then
 * a tag keeps its snapshot and a branch keeps its newest minimum snapshots. The age phase also
 * keeps each branch's ancestors younger than the branch's own snapshot age limit, or the job's age
 * limit, and every snapshot outside all branches and tags that is younger than the job's age limit.
 * If more snapshots remain than the version limit, the version phase then keeps only what branches
 * and tags keep, with the version limit as the minimum of every branch that sets none.
 */
@Value
public class SnapshotExpirationAssessment {
  private static final String MAIN_BRANCH = "main";
  private static final String DELETE_OPERATION = "delete";
  private static final String REPLACE_OPERATION = "replace";
  private static final List<String> REMOVAL_COUNTS =
      Arrays.asList(
          "deleted-data-files",
          "deleted-records",
          "added-delete-files",
          "added-position-deletes",
          "added-equality-deletes");

  /** A moment that never comes: {@code main} is never dropped, and keeps its newest snapshots. */
  private static final Instant NEVER = Instant.MAX;

  /** When the assessed metadata was committed. */
  @NonNull Instant metadataUpdatedAt;

  /** When the assessment was made. */
  @NonNull Instant assessedAt;

  @NonNull Optional<Instant> expirableSince;

  @NonNull Optional<Instant> nextDueAt;

  /** Whether any retained snapshot is exposing, removable now or not. */
  boolean retainedDeletes;

  /** Assesses the table as of {@code now}. */
  public static SnapshotExpirationAssessment assess(TableSnapshots table, Instant now) {
    SnapshotExpirationPolicy policy =
        SnapshotExpirationPolicy.fromTableProperties(table.getProperties());
    Map<Long, TableSnapshots.Snapshot> snapshotsById =
        table.getSnapshots().stream()
            .collect(Collectors.toMap(TableSnapshots.Snapshot::getId, Function.identity()));
    List<Line> lines =
        table.getReferences().stream()
            .filter(reference -> snapshotsById.containsKey(reference.getSnapshotId()))
            .map(
                reference ->
                    new Line(
                        reference,
                        reference.isBranch()
                            ? ancestry(reference.getSnapshotId(), snapshotsById)
                            : Collections.singletonList(reference.getSnapshotId())))
            .collect(Collectors.toList());
    Set<Long> exposing = exposingSnapshots(table.getSnapshots(), snapshotsById);

    boolean versionPhaseRuns =
        policy.getMaxVersions() > 0
            && table.getSnapshots().stream()
                    .filter(
                        snapshot ->
                            agePhaseRemovesAt(snapshot, lines, snapshotsById, policy).isAfter(now))
                    .count()
                > policy.getMaxVersions();
    List<Instant> removableMoments =
        exposing.stream()
            .map(snapshotsById::get)
            .map(
                snapshot ->
                    versionPhaseRuns
                        ? earlier(
                            agePhaseRemovesAt(snapshot, lines, snapshotsById, policy),
                            versionPhaseRemovesAt(snapshot, lines, snapshotsById, policy))
                        : agePhaseRemovesAt(snapshot, lines, snapshotsById, policy))
            .filter(moment -> !NEVER.equals(moment))
            .collect(Collectors.toList());

    return new SnapshotExpirationAssessment(
        table.getMetadataUpdatedAt(),
        now,
        removableMoments.stream()
            .filter(moment -> !moment.isAfter(now))
            .min(Comparator.naturalOrder()),
        removableMoments.stream()
            .filter(moment -> moment.isAfter(now))
            .min(Comparator.naturalOrder()),
        !exposing.isEmpty());
  }

  /**
   * Snapshots that can still see data a later commit removed: the parent of each data-removing
   * snapshot with that parent's retained ancestors, and every snapshot older than a table replace,
   * which commits a snapshot without a parent.
   */
  private static Set<Long> exposingSnapshots(
      List<TableSnapshots.Snapshot> snapshots, Map<Long, TableSnapshots.Snapshot> snapshotsById) {
    Stream<Long> beforeRemovals =
        snapshots.stream()
            .filter(SnapshotExpirationAssessment::removesData)
            .map(TableSnapshots.Snapshot::getParentId)
            .filter(Optional::isPresent)
            .flatMap(parent -> ancestry(parent.get(), snapshotsById).stream());
    Stream<Long> beforeReplaces =
        snapshots.stream()
            .filter(snapshot -> !snapshot.getParentId().isPresent())
            .flatMap(
                replace ->
                    snapshots.stream()
                        .filter(older -> older.getCreatedAt().isBefore(replace.getCreatedAt())))
            .map(TableSnapshots.Snapshot::getId);
    return Stream.concat(beforeRemovals, beforeReplaces).collect(Collectors.toSet());
  }

  /**
   * Whether the commit removed rows: a delete, or an overwrite that removed data files or rows or
   * added delete files (merge-on-read). A replace, such as compaction, rewrites the same rows and
   * removes none.
   */
  private static boolean removesData(TableSnapshots.Snapshot snapshot) {
    Optional<String> operation = snapshot.getOperation();
    return !operation.filter(REPLACE_OPERATION::equals).isPresent()
        && (operation.filter(DELETE_OPERATION::equals).isPresent()
            || REMOVAL_COUNTS.stream()
                .map(snapshot.getSummary()::get)
                .anyMatch(SnapshotExpirationAssessment::positive));
  }

  private static boolean positive(String count) {
    try {
      return count != null && Long.parseLong(count.trim()) > 0;
    } catch (NumberFormatException malformed) {
      return false;
    }
  }

  /**
   * When the age phase first removes the snapshot. While a live branch or tag still has the
   * snapshot on its line, the job removes it as soon as none of them keeps it. Once every branch
   * and tag on it has been dropped, the job keeps it until it is older than the job's age limit.
   */
  private static Instant agePhaseRemovesAt(
      TableSnapshots.Snapshot snapshot,
      List<Line> lines,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    Instant keptUntil =
        lines.stream()
            .filter(line -> line.contains(snapshot))
            .map(
                line -> {
                  TableSnapshots.Reference reference = line.getReference();
                  Instant droppedAt = droppedAt(reference, snapshotsById, policy);
                  int minimum =
                      Math.max(
                          1,
                          reference.getMinSnapshotsToKeep().orElse(policy.getMinSnapshotsToKeep()));
                  Duration maxSnapshotAge =
                      reference
                          .getMaxSnapshotAgeMillis()
                          .map(Duration::ofMillis)
                          .orElse(policy.getMaxSnapshotAge());
                  return line.position(snapshot) < minimum
                      ? droppedAt
                      : earlier(droppedAt, snapshot.getCreatedAt().plus(maxSnapshotAge));
                })
            .max(Comparator.naturalOrder())
            .orElse(Instant.MIN);
    Instant onALineUntil =
        lines.stream()
            .filter(line -> line.contains(snapshot))
            .map(line -> droppedAt(line.getReference(), snapshotsById, policy))
            .max(Comparator.naturalOrder())
            .orElse(Instant.MIN);
    return keptUntil.isBefore(onALineUntil)
        ? keptUntil
        : later(keptUntil, snapshot.getCreatedAt().plus(policy.getMaxSnapshotAge()));
  }

  /**
   * When the version phase first removes the snapshot. A branch keeps its newest {@code
   * minSnapshotsToKeep} ancestors, or {@code maxVersions} when it sets none, plus its ancestors
   * younger than its own snapshot age limit when it sets one. An ancestor further back became
   * excess when the ancestor that many positions newer was created. A snapshot on no line is excess
   * from creation.
   */
  private static Instant versionPhaseRemovesAt(
      TableSnapshots.Snapshot snapshot,
      List<Line> lines,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    return lines.stream()
        .filter(line -> line.contains(snapshot))
        .map(
            line -> {
              TableSnapshots.Reference reference = line.getReference();
              Instant droppedAt = droppedAt(reference, snapshotsById, policy);
              int minimum =
                  Math.max(1, reference.getMinSnapshotsToKeep().orElse(policy.getMaxVersions()));
              int position = line.position(snapshot);
              if (position < minimum) {
                return droppedAt;
              }
              Instant excessSince =
                  snapshotsById.get(line.getSnapshotIds().get(position - minimum)).getCreatedAt();
              Instant agedOut =
                  reference
                      .getMaxSnapshotAgeMillis()
                      .map(age -> snapshot.getCreatedAt().plus(Duration.ofMillis(age)))
                      .orElse(Instant.MIN);
              return earlier(droppedAt, later(excessSince, agedOut));
            })
        .max(Comparator.naturalOrder())
        .orElse(snapshot.getCreatedAt());
  }

  /**
   * When the job drops a branch or tag: its snapshot's creation plus the reference's age limit.
   * {@code main} is never dropped.
   */
  private static Instant droppedAt(
      TableSnapshots.Reference reference,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    if (MAIN_BRANCH.equals(reference.getName())) {
      return NEVER;
    }
    Duration maxRefAge =
        reference.getMaxRefAgeMillis().map(Duration::ofMillis).orElse(policy.getMaxRefAge());
    return snapshotsById.get(reference.getSnapshotId()).getCreatedAt().plus(maxRefAge);
  }

  private static Instant earlier(Instant first, Instant second) {
    return first.isBefore(second) ? first : second;
  }

  private static Instant later(Instant first, Instant second) {
    return first.isAfter(second) ? first : second;
  }

  /**
   * The snapshots a branch or tag points at, newest first: a branch's ancestry, a tag's snapshot.
   */
  @Value
  private static class Line {
    TableSnapshots.Reference reference;

    List<Long> snapshotIds;

    Map<Long, Integer> positions;

    Line(TableSnapshots.Reference reference, List<Long> snapshotIds) {
      this.reference = reference;
      this.snapshotIds = snapshotIds;
      this.positions =
          IntStream.range(0, snapshotIds.size())
              .boxed()
              .collect(Collectors.toMap(snapshotIds::get, Function.identity()));
    }

    boolean contains(TableSnapshots.Snapshot snapshot) {
      return positions.containsKey(snapshot.getId());
    }

    /** Zero for the newest snapshot on the line. */
    int position(TableSnapshots.Snapshot snapshot) {
      return positions.get(snapshot.getId());
    }
  }

  /**
   * The snapshot and its ancestors still in the table, newest first. A loop, because Java 8 streams
   * cannot stop at the first missing parent.
   */
  private static List<Long> ancestry(long snapshotId, Map<Long, TableSnapshots.Snapshot> byId) {
    List<Long> ancestry = new ArrayList<>();
    Optional<TableSnapshots.Snapshot> current = Optional.ofNullable(byId.get(snapshotId));
    while (current.isPresent()) {
      ancestry.add(current.get().getId());
      current = current.get().getParentId().map(byId::get);
    }
    return ancestry;
  }
}
