package com.linkedin.openhouse.optimizer.analyzer;

import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.NonNull;
import lombok.Value;

/**
 * Whether a table has snapshot expiration work, read from the snapshots, branches, tags and table
 * properties on its stats.
 *
 * <p>Work exists only where expiration makes deleted data unreachable. A retained snapshot is
 * <i>exposing</i> when it can still see data that a later commit removed: a later commit on its
 * line removed rows, or a later table replace reset the table. Time travel to an exposing snapshot
 * reaches deleted data. A table that only appends, or only compacts, has no exposing snapshot and
 * never has work, however many snapshots it keeps.
 *
 * <p>Each exposing snapshot is due at the later of two moments: the commit that made it exposing,
 * from which removing it makes deleted data unreachable, and the moment the snapshot expiration job
 * first removes it, if the table does not change. The assessment keeps two of those due moments.
 * {@link #expirableSince} is the earliest moment that has passed: the table is due, and the
 * deadline for expiring it counts from there. {@link #nextDueAt} is the earliest moment still to
 * come, and is empty when no exposing snapshot becomes removable without a new commit.
 *
 * <p>The moments follow the job, which runs Iceberg's snapshot removal in two phases: an age phase,
 * then a version phase. Both drop a branch or tag other than {@code main} once its snapshot is
 * older than its age limit, its own or the table's, and keep one with neither limit, as Iceberg
 * does. Each phase keeps these snapshots and removes the rest:
 *
 * <ol>
 *   <li>The age phase keeps each live tag's snapshot. On each live branch it keeps the newest
 *       {@code minSnapshotsToKeep} snapshots, the branch's own value or the table's, and the
 *       ancestors younger than the branch's own snapshot age limit or the job's age limit. It also
 *       keeps every snapshot outside all live branches and tags that is younger than the job's age
 *       limit.
 *   <li>If more snapshots remain than the version limit, the version phase keeps each live tag's
 *       snapshot. On each live branch it keeps the newest {@code minSnapshotsToKeep} snapshots, the
 *       branch's own value or the version limit, and the ancestors younger than the branch's own
 *       snapshot age limit.
 * </ol>
 *
 * <p>A branch keeps its newest snapshots at any age, so an ancestor further back becomes removable
 * only once newer commits push it out of them.
 */
@Value
class SnapshotExpirationAssessment {
  private static final String MAIN_BRANCH = "main";
  private static final String DELETE_OPERATION = "delete";
  private static final String REPLACE_OPERATION = "replace";

  /** A moment that never comes: {@code main} is never dropped, and keeps its newest snapshots. */
  private static final Instant NEVER = Instant.MAX;

  @NonNull Optional<Instant> expirableSince;

  @NonNull Optional<Instant> nextDueAt;

  /** Assesses the table as of {@code now}. */
  static SnapshotExpirationAssessment assess(TableStatsDto stats, Instant now) {
    SnapshotExpirationPolicy policy =
        SnapshotExpirationPolicy.fromTableProperties(stats.getTableProperties());
    Map<Long, Snapshot> snapshotsById =
        stats.getSnapshots().stream()
            .collect(Collectors.toMap(Snapshot::getSnapshotId, Function.identity()));
    List<Line> lines =
        stats.getRefs().stream()
            .filter(ref -> snapshotsById.containsKey(ref.getSnapshotId()))
            .map(
                ref ->
                    new Line(
                        ref,
                        ref.isBranch()
                            ? ancestry(ref.getSnapshotId(), snapshotsById)
                                .map(Snapshot::getSnapshotId)
                                .collect(Collectors.toList())
                            : Collections.singletonList(ref.getSnapshotId())))
            .collect(Collectors.toList());
    Map<Long, Instant> exposedAt = exposedAt(stats.getSnapshots(), snapshotsById);

    Optional<Integer> versionPhaseLimit =
        policy
            .getMaxVersions()
            .filter(
                maxVersions ->
                    stats.getSnapshots().stream()
                            .filter(
                                snapshot ->
                                    agePhaseRemovesAt(snapshot, lines, snapshotsById, policy)
                                        .isAfter(now))
                            .count()
                        > maxVersions);
    List<Instant> dueMoments =
        exposedAt.entrySet().stream()
            .map(
                exposed -> {
                  Snapshot snapshot = snapshotsById.get(exposed.getKey());
                  Instant agePhaseMoment =
                      agePhaseRemovesAt(snapshot, lines, snapshotsById, policy);
                  Instant removedAt =
                      versionPhaseLimit
                          .map(
                              maxVersions ->
                                  earlier(
                                      agePhaseMoment,
                                      versionPhaseRemovesAt(
                                          snapshot, lines, snapshotsById, policy, maxVersions)))
                          .orElse(agePhaseMoment);
                  return later(exposed.getValue(), removedAt);
                })
            .filter(moment -> !NEVER.equals(moment))
            .collect(Collectors.toList());

    return new SnapshotExpirationAssessment(
        dueMoments.stream().filter(moment -> !moment.isAfter(now)).min(Comparator.naturalOrder()),
        dueMoments.stream().filter(moment -> moment.isAfter(now)).min(Comparator.naturalOrder()));
  }

  /**
   * Snapshots that can still see data a later commit removed, each with the commit time from which
   * it can: the parent of each data-removing snapshot with that parent's retained ancestors, from
   * the removing commit, and every snapshot older than the newest table replace, which commits a
   * snapshot without a parent, from that replace.
   *
   * <p>The removing commits are walked oldest first, and the walk up from each parent stops at the
   * first snapshot already marked, because an older commit marked it and its ancestors, so each
   * snapshot is visited once.
   */
  private static Map<Long, Instant> exposedAt(
      List<Snapshot> snapshots, Map<Long, Snapshot> snapshotsById) {
    List<Snapshot> removals =
        snapshots.stream()
            .filter(SnapshotExpirationAssessment::removesData)
            .sorted(Comparator.comparing(Snapshot::getCommittedAt))
            .collect(Collectors.toList());
    Map<Long, Instant> exposedAt = new HashMap<>();
    for (Snapshot removal : removals) {
      Optional<Snapshot> current = removal.getParentId().map(snapshotsById::get);
      while (current.isPresent()
          && exposedAt.putIfAbsent(current.get().getSnapshotId(), removal.getCommittedAt())
              == null) {
        current = current.get().getParentId().map(snapshotsById::get);
      }
    }
    snapshots.stream()
        .filter(snapshot -> snapshot.getParentId().isEmpty())
        .map(Snapshot::getCommittedAt)
        .max(Comparator.naturalOrder())
        .ifPresent(
            newestReplace ->
                snapshots.stream()
                    .filter(older -> older.getCommittedAt().isBefore(newestReplace))
                    .forEach(
                        older ->
                            exposedAt.merge(
                                older.getSnapshotId(),
                                newestReplace,
                                SnapshotExpirationAssessment::earlier)));
    return exposedAt;
  }

  /**
   * Whether the commit removed rows: a delete, or an overwrite that removed data files or rows or
   * added delete files (merge-on-read). A replace, such as compaction, rewrites the same rows and
   * removes none.
   */
  private static boolean removesData(Snapshot snapshot) {
    Optional<String> operation = snapshot.getOperation();
    return operation.filter(REPLACE_OPERATION::equals).isEmpty()
        && (operation.filter(DELETE_OPERATION::equals).isPresent()
            || snapshot.getDeletedDataFiles() > 0
            || snapshot.getDeletedRecords() > 0
            || snapshot.getAddedDeleteFiles() > 0);
  }

  /**
   * When the age phase first removes the snapshot. While a live branch or tag still has the
   * snapshot on its line, the job removes it as soon as none of them keeps it. A branch keeps its
   * newest {@code minSnapshotsToKeep} ancestors at any age, so an ancestor further back is
   * removable once it is older than the age limit and the ancestor that many positions newer was
   * committed. Once every branch and tag on it has been dropped, the job keeps it until it is older
   * than the job's age limit.
   */
  private static Instant agePhaseRemovesAt(
      Snapshot snapshot,
      List<Line> lines,
      Map<Long, Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy) {
    Instant keptUntil =
        lines.stream()
            .filter(line -> line.contains(snapshot))
            .map(
                line -> {
                  SnapshotRef ref = line.getRef();
                  Instant droppedAt = droppedAt(ref, snapshotsById, policy);
                  int minimum =
                      Math.max(
                          1, ref.getMinSnapshotsToKeep().orElse(policy.getMinSnapshotsToKeep()));
                  Duration maxSnapshotAge =
                      ref.getMaxSnapshotAgeMillis()
                          .map(Duration::ofMillis)
                          .orElse(policy.getMaxSnapshotAge());
                  int position = line.position(snapshot);
                  return position < minimum
                      ? droppedAt
                      : earlier(
                          droppedAt,
                          later(
                              snapshot.getCommittedAt().plus(maxSnapshotAge),
                              snapshotsById
                                  .get(line.getSnapshotIds().get(position - minimum))
                                  .getCommittedAt()));
                })
            .max(Comparator.naturalOrder())
            .orElse(Instant.MIN);
    Instant onALineUntil =
        lines.stream()
            .filter(line -> line.contains(snapshot))
            .map(line -> droppedAt(line.getRef(), snapshotsById, policy))
            .max(Comparator.naturalOrder())
            .orElse(Instant.MIN);
    return keptUntil.isBefore(onALineUntil)
        ? keptUntil
        : later(keptUntil, snapshot.getCommittedAt().plus(policy.getMaxSnapshotAge()));
  }

  /**
   * When the version phase first removes the snapshot. A branch keeps its newest {@code
   * minSnapshotsToKeep} ancestors, or {@code maxVersions} when it sets none, plus its ancestors
   * younger than its own snapshot age limit when it sets one. An ancestor further back became
   * excess when the ancestor that many positions newer was committed. A snapshot on no line is
   * excess from its commit.
   */
  private static Instant versionPhaseRemovesAt(
      Snapshot snapshot,
      List<Line> lines,
      Map<Long, Snapshot> snapshotsById,
      SnapshotExpirationPolicy policy,
      int maxVersions) {
    return lines.stream()
        .filter(line -> line.contains(snapshot))
        .map(
            line -> {
              SnapshotRef ref = line.getRef();
              Instant droppedAt = droppedAt(ref, snapshotsById, policy);
              int minimum = Math.max(1, ref.getMinSnapshotsToKeep().orElse(maxVersions));
              int position = line.position(snapshot);
              if (position < minimum) {
                return droppedAt;
              }
              Instant excessSince =
                  snapshotsById.get(line.getSnapshotIds().get(position - minimum)).getCommittedAt();
              Instant agedOut =
                  ref.getMaxSnapshotAgeMillis()
                      .map(age -> snapshot.getCommittedAt().plus(Duration.ofMillis(age)))
                      .orElse(Instant.MIN);
              return earlier(droppedAt, later(excessSince, agedOut));
            })
        .max(Comparator.naturalOrder())
        .orElse(snapshot.getCommittedAt());
  }

  /**
   * When the job drops a branch or tag: its snapshot's commit plus the ref's age limit, or the
   * table's. {@code main}, and a branch or tag with neither limit, is never dropped.
   */
  private static Instant droppedAt(
      SnapshotRef ref, Map<Long, Snapshot> snapshotsById, SnapshotExpirationPolicy policy) {
    if (MAIN_BRANCH.equals(ref.getName())) {
      return NEVER;
    }
    return ref.getMaxRefAgeMillis()
        .map(Duration::ofMillis)
        .or(policy::getMaxRefAge)
        .map(maxRefAge -> snapshotsById.get(ref.getSnapshotId()).getCommittedAt().plus(maxRefAge))
        .orElse(NEVER);
  }

  private static Instant earlier(Instant first, Instant second) {
    return first.isBefore(second) ? first : second;
  }

  private static Instant later(Instant first, Instant second) {
    return first.isAfter(second) ? first : second;
  }

  /** The snapshot and its ancestors still in the table, newest first. */
  private static Stream<Snapshot> ancestry(long snapshotId, Map<Long, Snapshot> snapshotsById) {
    return Stream.iterate(
            Optional.ofNullable(snapshotsById.get(snapshotId)),
            Optional::isPresent,
            current -> current.get().getParentId().map(snapshotsById::get))
        .map(Optional::get);
  }

  /**
   * The snapshots a branch or tag points at, newest first: a branch's ancestry, a tag's snapshot.
   */
  @Value
  private static class Line {
    SnapshotRef ref;

    List<Long> snapshotIds;

    Map<Long, Integer> positions;

    Line(SnapshotRef ref, List<Long> snapshotIds) {
      this.ref = ref;
      this.snapshotIds = snapshotIds;
      this.positions =
          IntStream.range(0, snapshotIds.size())
              .boxed()
              .collect(Collectors.toMap(snapshotIds::get, Function.identity()));
    }

    boolean contains(Snapshot snapshot) {
      return positions.containsKey(snapshot.getSnapshotId());
    }

    /** Zero for the newest snapshot on the line. */
    int position(Snapshot snapshot) {
      return positions.get(snapshot.getSnapshotId());
    }
  }
}
