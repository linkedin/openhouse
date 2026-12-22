package com.linkedin.openhouse.optimizer.expiration;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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
 * <i>exposing</i> when a later commit on its line removed data it can still see, so time travel to
 * it reaches deleted data. A table that only appends, or only compacts, has no exposing snapshot
 * and never has work, however many snapshots it keeps.
 *
 * <p>Each exposing item snapshot expiration could remove (an exposing snapshot, or a stale branch
 * or tag on one) has the moment it became, or will become, removable. The assessment keeps two of
 * those moments:
 *
 * <ul>
 *   <li>{@link #getExpirableSince()}: the earliest moment among items removable now. The table is
 *       due; the deadline for expiring it counts from here.
 *   <li>{@link #getNextDueAt()}: the earliest moment among items not yet removable, if the table
 *       does not change. Absent when nothing becomes removable without a new commit.
 * </ul>
 *
 * <p>The assessment follows the snapshot expiration job's two phases: snapshots older than the age
 * limit go first, then, if more snapshots remain than the version limit, the oldest beyond it.
 */
@Value
public class SnapshotExpirationAssessment {
  private static final String MAIN_BRANCH = "main";

  /** When the assessed metadata was committed. */
  @NonNull Instant metadataUpdatedAt;

  /** When the assessment was made. */
  @NonNull Instant assessedAt;

  Instant expirableSince;

  Instant nextDueAt;

  /** Whether any retained snapshot is exposing, removable now or not. */
  boolean retainedDeletes;

  public Optional<Instant> getExpirableSince() {
    return Optional.ofNullable(expirableSince);
  }

  public Optional<Instant> getNextDueAt() {
    return Optional.ofNullable(nextDueAt);
  }

  /** Assesses the table as of {@code now}. */
  public static SnapshotExpirationAssessment assess(TableSnapshots table, Instant now) {
    SnapshotExpirationPolicy policy =
        SnapshotExpirationPolicy.fromTableProperties(table.getProperties());
    Map<Long, TableSnapshots.Snapshot> snapshotsById =
        table.getSnapshots().stream()
            .collect(Collectors.toMap(TableSnapshots.Snapshot::getSnapshotId, Function.identity()));
    Set<Long> exposing = exposingSnapshots(snapshotsById);

    List<TableSnapshots.Reference> liveReferences =
        table.getReferences().stream()
            .filter(reference -> snapshotsById.containsKey(reference.getSnapshotId()))
            .filter(
                reference ->
                    referenceRemovableAt(reference, snapshotsById, policy)
                        .map(removableAt -> removableAt.isAfter(now))
                        .orElse(true))
            .collect(Collectors.toList());
    Set<Long> keptByReferences =
        liveReferences.stream()
            .flatMap(reference -> keptSnapshots(reference, snapshotsById, policy).stream())
            .collect(Collectors.toSet());

    List<Instant> removableMoments =
        Stream.of(
                expiredReferenceMoments(table, snapshotsById, exposing, policy),
                agedSnapshotMoments(table, keptByReferences, exposing, policy),
                excessVersionMoments(
                    table, snapshotsById, liveReferences, keptByReferences, exposing, policy, now))
            .flatMap(Function.identity())
            .collect(Collectors.toList());

    return new SnapshotExpirationAssessment(
        table.getMetadataUpdatedAt(),
        now,
        removableMoments.stream()
            .filter(moment -> !moment.isAfter(now))
            .min(Comparator.naturalOrder())
            .orElse(null),
        removableMoments.stream()
            .filter(moment -> moment.isAfter(now))
            .min(Comparator.naturalOrder())
            .orElse(null),
        !exposing.isEmpty());
  }

  /**
   * Snapshots that can still see data a later commit removed: the parent of each data-removing
   * snapshot and that parent's retained ancestors.
   */
  private static Set<Long> exposingSnapshots(Map<Long, TableSnapshots.Snapshot> snapshotsById) {
    return snapshotsById.values().stream()
        .filter(TableSnapshots.Snapshot::isRemovedData)
        .map(TableSnapshots.Snapshot::getParentSnapshotId)
        .filter(Optional::isPresent)
        .flatMap(parent -> ancestry(parent.get(), snapshotsById).stream())
        .collect(Collectors.toSet());
  }

  /**
   * When a branch or tag other than {@code main} becomes removable: its snapshot's creation plus
   * the reference's age limit. Empty for {@code main}, which never expires.
   */
  private static Optional<Instant> referenceRemovableAt(
      TableSnapshots.Reference reference,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    if (MAIN_BRANCH.equals(reference.getName())) {
      return Optional.empty();
    }
    Duration maxRefAge =
        reference.getMaxRefAgeMillis().map(Duration::ofMillis).orElse(policy.getMaxRefAge());
    return Optional.of(snapshotsById.get(reference.getSnapshotId()).getCreatedAt().plus(maxRefAge));
  }

  private static Stream<Instant> expiredReferenceMoments(
      TableSnapshots table,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      Set<Long> exposing,
      SnapshotExpirationPolicy policy) {
    return table.getReferences().stream()
        .filter(reference -> exposing.contains(reference.getSnapshotId()))
        .map(reference -> referenceRemovableAt(reference, snapshotsById, policy))
        .filter(Optional::isPresent)
        .map(Optional::get);
  }

  /**
   * Exposing snapshots outside every live reference's kept set become removable once older than the
   * limit.
   */
  private static Stream<Instant> agedSnapshotMoments(
      TableSnapshots table,
      Set<Long> keptByReferences,
      Set<Long> exposing,
      SnapshotExpirationPolicy policy) {
    return table.getSnapshots().stream()
        .filter(snapshot -> exposing.contains(snapshot.getSnapshotId()))
        .filter(snapshot -> !keptByReferences.contains(snapshot.getSnapshotId()))
        .map(snapshot -> snapshot.getCreatedAt().plus(policy.getMaxSnapshotAge()));
  }

  /**
   * The version phase runs after the age phase, on what remains: young snapshots and those a live
   * reference keeps. It keeps the newest {@code maxVersions} snapshots of {@code main} and what
   * other live references keep, and removes every other remaining snapshot. A snapshot on {@code
   * main} became excess when the snapshot {@code maxVersions} positions newer was created; a
   * snapshot off {@code main} is excess from creation.
   */
  private static Stream<Instant> excessVersionMoments(
      TableSnapshots table,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      List<TableSnapshots.Reference> liveReferences,
      Set<Long> keptByReferences,
      Set<Long> exposing,
      SnapshotExpirationPolicy policy,
      Instant now) {
    int maxVersions = policy.getMaxVersions();
    if (maxVersions == 0) {
      return Stream.empty();
    }
    Set<Long> keptByOtherReferences =
        liveReferences.stream()
            .filter(reference -> !MAIN_BRANCH.equals(reference.getName()))
            .flatMap(reference -> keptSnapshots(reference, snapshotsById, policy).stream())
            .collect(Collectors.toSet());
    List<TableSnapshots.Snapshot> remainingAfterAgePhase =
        table.getSnapshots().stream()
            .filter(
                snapshot ->
                    keptByReferences.contains(snapshot.getSnapshotId())
                        || snapshot.getCreatedAt().plus(policy.getMaxSnapshotAge()).isAfter(now))
            .collect(Collectors.toList());
    if (remainingAfterAgePhase.size() <= maxVersions) {
      return Stream.empty();
    }
    List<Long> mainAncestry =
        liveReferences.stream()
            .filter(reference -> MAIN_BRANCH.equals(reference.getName()))
            .findFirst()
            .map(main -> ancestry(main.getSnapshotId(), snapshotsById))
            .orElse(Collections.emptyList());
    Map<Long, Integer> mainPosition =
        IntStream.range(0, mainAncestry.size())
            .boxed()
            .collect(Collectors.toMap(mainAncestry::get, Function.identity()));
    return remainingAfterAgePhase.stream()
        .filter(snapshot -> exposing.contains(snapshot.getSnapshotId()))
        .filter(snapshot -> !keptByOtherReferences.contains(snapshot.getSnapshotId()))
        .filter(
            snapshot ->
                Optional.ofNullable(mainPosition.get(snapshot.getSnapshotId()))
                    .map(position -> position >= maxVersions)
                    .orElse(true))
        .map(
            snapshot ->
                Optional.ofNullable(mainPosition.get(snapshot.getSnapshotId()))
                    .map(
                        position ->
                            snapshotsById
                                .get(mainAncestry.get(position - maxVersions))
                                .getCreatedAt())
                    .orElse(snapshot.getCreatedAt()));
  }

  /** A tag keeps its snapshot; a branch keeps its newest {@code minSnapshotsToKeep} ancestors. */
  private static List<Long> keptSnapshots(
      TableSnapshots.Reference reference,
      Map<Long, TableSnapshots.Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    if (!reference.isBranch()) {
      return Collections.singletonList(reference.getSnapshotId());
    }
    int keep =
        Math.max(1, reference.getMinSnapshotsToKeep().orElse(policy.getMinSnapshotsToKeep()));
    return ancestry(reference.getSnapshotId(), snapshotsById).stream()
        .limit(keep)
        .collect(Collectors.toList());
  }

  /**
   * The snapshot and its ancestors still in the table, newest first. A loop, because Java 8 streams
   * cannot stop at the first missing parent.
   */
  private static List<Long> ancestry(long snapshotId, Map<Long, TableSnapshots.Snapshot> byId) {
    List<Long> ancestry = new ArrayList<>();
    Optional<TableSnapshots.Snapshot> current = Optional.ofNullable(byId.get(snapshotId));
    while (current.isPresent()) {
      ancestry.add(current.get().getSnapshotId());
      current = current.get().getParentSnapshotId().map(byId::get);
    }
    return ancestry;
  }
}
