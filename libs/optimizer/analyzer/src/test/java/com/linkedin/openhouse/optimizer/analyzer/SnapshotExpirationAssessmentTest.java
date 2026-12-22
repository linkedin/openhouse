package com.linkedin.openhouse.optimizer.analyzer;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.Snapshot;
import com.linkedin.openhouse.optimizer.model.TableStatsDto.SnapshotRef;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class SnapshotExpirationAssessmentTest {
  private static final Instant NOW = Instant.parse("2026-12-21T12:00:00Z");

  @Test
  void singleSnapshotIsDormant() {
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(append(1, Optional.empty(), NOW.minus(Duration.ofDays(30)))),
            List.of(main(1)),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void appendOnlyTableIsDormantHoweverOldItsSnapshots() {
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(30))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofDays(20))),
                append(3, Optional.of(2L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(3)),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void snapshotBeforeADeleteIsDueFromWhenItAgedOut() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), replaced),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(1)))),
            List.of(main(2)),
            Map.of());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void onlySnapshotsBeforeTheDeleteCount() {
    Instant beforeDelete = NOW.minus(Duration.ofDays(1));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), beforeDelete),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(20))),
                append(3, Optional.of(2L), NOW.minus(Duration.ofHours(10))),
                append(4, Optional.of(3L), NOW)),
            List.of(main(4)),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(beforeDelete.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void everySnapshotBeforeTheNewestDeleteCounts() {
    Instant first = NOW.minus(Duration.ofDays(5));
    Instant firstDelete = NOW.minus(Duration.ofDays(2));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), first),
                delete(2, Optional.of(1L), firstDelete),
                append(3, Optional.of(2L), NOW.minus(Duration.ofDays(1))),
                delete(4, Optional.of(3L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(4)),
            Map.of());

    assertEquals(Optional.of(first.plus(Duration.ofDays(3))), assessment.getExpirableSince());
    assertEquals(Optional.of(firstDelete.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void quietTableThatTakesADeleteIsDueFromTheDelete() {
    Instant deleted = NOW.minus(Duration.ofHours(1));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(20))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofDays(10))),
                delete(3, Optional.of(2L), deleted)),
            List.of(main(3)),
            Map.of());

    assertEquals(Optional.of(deleted), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void tableReplaceMakesEverySnapshotBeforeItDueFromTheReplace() {
    Instant replaced = NOW.minus(Duration.ofHours(1));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(5))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofDays(4))),
                append(3, Optional.empty(), replaced)),
            List.of(main(3)),
            Map.of());

    assertEquals(Optional.of(replaced), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void historyPolicyAgeReplacesDefault() {
    Instant replaced = NOW.minus(Duration.ofHours(30));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), replaced),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(20)))),
            List.of(main(2)),
            Map.of("policies", "{\"history\":{\"maxAge\":\"24\",\"granularity\":\"HOUR\"}}"));

    assertEquals(Optional.of(replaced.plus(Duration.ofHours(24))), assessment.getExpirableSince());
  }

  @Test
  void minimumSnapshotsKeptOnMainLeaveQuietTableDormant() {
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(9)))),
            List.of(main(2)),
            Map.of("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void minimumSnapshotsKeepASnapshotBeforeADeleteUntilANewerCommitPushesItOut() {
    Instant pushedOut = NOW.minus(Duration.ofHours(1));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(9))),
                append(3, Optional.of(2L), pushedOut)),
            List.of(main(3)),
            Map.of("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.of(pushedOut), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void mainsOwnMinimumSnapshotsReplacesTheTables() {
    SnapshotRef mainKeepingTwo =
        SnapshotRef.builder()
            .name("main")
            .snapshotId(2)
            .branch(true)
            .maxRefAgeMillis(Optional.empty())
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.of(2))
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(9)))),
            List.of(mainKeepingTwo),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void tagWithoutAgeLimitKeepsASnapshotBeforeADelete() {
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(30))),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(2), tag("audit", 1)),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void tagPastTableRefAgeIsDue() {
    Instant tagged = NOW.minus(Duration.ofDays(6));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), tagged),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(2)))),
            List.of(main(2), tag("audit", 1)),
            Map.of("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(5).toMillis())));

    assertEquals(Optional.of(tagged.plus(Duration.ofDays(5))), assessment.getExpirableSince());
  }

  @Test
  void tagOnASnapshotBeforeADeleteIsDueWhenTheTableRefAgePasses() {
    Instant tagged = NOW.minus(Duration.ofDays(5));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), tagged),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(2), tag("audit", 1)),
            Map.of("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(7).toMillis())));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(tagged.plus(Duration.ofDays(7))), assessment.getNextDueAt());
  }

  @Test
  void droppedTagLeavesItsSnapshotUntilTheSnapshotAgesOut() {
    Instant tagged = NOW.minus(Duration.ofDays(2));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), tagged),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(2), tag("audit", 1)),
            Map.of("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(1).toMillis())));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(tagged.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void staleTagOnAppendOnlyHistoryIsNotWork() {
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(30))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(2), tag("audit", 1)),
            Map.of("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(1).toMillis())));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void branchOwnRefAgeReplacesTheTables() {
    Instant branched = NOW.minus(Duration.ofDays(5));
    SnapshotRef auditBranch =
        SnapshotRef.builder()
            .name("audit")
            .snapshotId(1)
            .branch(true)
            .maxRefAgeMillis(Optional.of(Duration.ofDays(4).toMillis()))
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), branched),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofDays(2)))),
            List.of(main(2), auditBranch),
            Map.of("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(9).toMillis())));

    assertEquals(Optional.of(branched.plus(Duration.ofDays(4))), assessment.getExpirableSince());
  }

  @Test
  void branchOwnSnapshotAgeKeepsItsSnapshotsBeforeADelete() {
    Instant beforeDelete = NOW.minus(Duration.ofDays(5));
    SnapshotRef auditBranch =
        SnapshotRef.builder()
            .name("audit")
            .snapshotId(3)
            .branch(true)
            .maxRefAgeMillis(Optional.of(Duration.ofDays(60).toMillis()))
            .maxSnapshotAgeMillis(Optional.of(Duration.ofDays(30).toMillis()))
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                append(2, Optional.of(1L), beforeDelete),
                delete(3, Optional.of(2L), NOW.minus(Duration.ofDays(4)))),
            List.of(main(1), auditBranch),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(beforeDelete.plus(Duration.ofDays(30))), assessment.getNextDueAt());
  }

  @Test
  void branchMinimumKeepsASnapshotBeforeADeleteUntilTheBranchIsDropped() {
    Instant branchDelete = NOW.minus(Duration.ofDays(4));
    SnapshotRef auditBranch =
        SnapshotRef.builder()
            .name("audit")
            .snapshotId(3)
            .branch(true)
            .maxRefAgeMillis(Optional.of(Duration.ofDays(7).toMillis()))
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofDays(5))),
                delete(3, Optional.of(2L), branchDelete)),
            List.of(main(1), auditBranch),
            Map.of("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(branchDelete.plus(Duration.ofDays(7))), assessment.getNextDueAt());
  }

  @Test
  void branchWithoutAgeLimitKeepsItsMinimumSnapshotsBeforeADelete() {
    SnapshotRef auditBranch =
        SnapshotRef.builder()
            .name("audit")
            .snapshotId(3)
            .branch(true)
            .maxRefAgeMillis(Optional.empty())
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofDays(5))),
                delete(3, Optional.of(2L), NOW.minus(Duration.ofDays(4)))),
            List.of(main(1), auditBranch),
            Map.of("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void versionLimitMakesSnapshotsBeforeADeleteDueWhenTheLimitWasExceeded() {
    Instant third = NOW.minus(Duration.ofHours(2));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofHours(4))),
                delete(2, Optional.of(1L), NOW.minus(Duration.ofHours(3))),
                append(3, Optional.of(2L), third),
                append(4, Optional.of(3L), NOW.minus(Duration.ofHours(1)))),
            List.of(main(4)),
            Map.of("policies", "{\"history\":{\"versions\":2}}"));

    assertEquals(Optional.of(third), assessment.getExpirableSince());
  }

  @Test
  void versionLimitKeepsTheNewestVersionsOfEveryBranch() {
    Instant branchDelete = NOW.minus(Duration.ofHours(1));
    Instant branchBeforeDelete = NOW.minus(Duration.ofHours(2));
    SnapshotRef auditBranch =
        SnapshotRef.builder()
            .name("audit")
            .snapshotId(5)
            .branch(true)
            .maxRefAgeMillis(Optional.empty())
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofHours(5))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofHours(4))),
                append(3, Optional.of(2L), NOW.minus(Duration.ofHours(3))),
                append(4, Optional.of(1L), branchBeforeDelete),
                delete(5, Optional.of(4L), branchDelete)),
            List.of(main(3), auditBranch),
            Map.of("policies", "{\"history\":{\"versions\":2}}"));

    assertEquals(Optional.of(branchDelete), assessment.getExpirableSince());
    assertEquals(
        Optional.of(branchBeforeDelete.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void versionLimitMakesASnapshotOffEveryBranchDueFromTheDeleteAfterIt() {
    Instant rolledBackDelete = NOW.minus(Duration.ofHours(2));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofHours(4))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofHours(3))),
                delete(3, Optional.of(2L), rolledBackDelete)),
            List.of(main(1)),
            Map.of("policies", "{\"history\":{\"versions\":1}}"));

    assertEquals(Optional.of(rolledBackDelete), assessment.getExpirableSince());
  }

  @Test
  void versionLimitTheTableDoesNotExceedLeavesSnapshotsToTheAgeLimit() {
    Instant rolledBack = NOW.minus(Duration.ofHours(3));
    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofHours(4))),
                append(2, Optional.of(1L), rolledBack),
                delete(3, Optional.of(2L), NOW.minus(Duration.ofHours(2)))),
            List.of(main(1)),
            Map.of("policies", "{\"history\":{\"versions\":3}}"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(rolledBack.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void versionLimitKeepsABranchsOwnMinimumSnapshots() {
    SnapshotRef mainKeepingThree =
        SnapshotRef.builder()
            .name("main")
            .snapshotId(3)
            .branch(true)
            .maxRefAgeMillis(Optional.empty())
            .maxSnapshotAgeMillis(Optional.empty())
            .minSnapshotsToKeep(Optional.of(3))
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), NOW.minus(Duration.ofHours(3))),
                append(2, Optional.of(1L), NOW.minus(Duration.ofHours(2))),
                delete(3, Optional.of(2L), NOW.minus(Duration.ofHours(1)))),
            List.of(mainKeepingThree),
            Map.of("policies", "{\"history\":{\"versions\":1}}"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void versionLimitKeepsABranchsAncestorsYoungerThanItsOwnSnapshotAge() {
    Instant first = NOW.minus(Duration.ofHours(3));
    SnapshotRef mainKeepingOneDay =
        SnapshotRef.builder()
            .name("main")
            .snapshotId(3)
            .branch(true)
            .maxRefAgeMillis(Optional.empty())
            .maxSnapshotAgeMillis(Optional.of(Duration.ofDays(1).toMillis()))
            .minSnapshotsToKeep(Optional.empty())
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(
                append(1, Optional.empty(), first),
                append(2, Optional.of(1L), NOW.minus(Duration.ofHours(2))),
                delete(3, Optional.of(2L), NOW.minus(Duration.ofHours(1)))),
            List.of(mainKeepingOneDay),
            Map.of("policies", "{\"history\":{\"versions\":1}}"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(first.plus(Duration.ofDays(1))), assessment.getNextDueAt());
  }

  @Test
  void deleteWhoseParentWasExpiredExposesNothing() {
    SnapshotExpirationAssessment withParent =
        assess(
            List.of(append(1, Optional.empty(), NOW), delete(2, Optional.of(1L), NOW)),
            List.of(main(2)),
            Map.of());
    SnapshotExpirationAssessment parentExpired =
        assess(List.of(delete(2, Optional.of(1L), NOW)), List.of(main(2)), Map.of());

    assertEquals(Optional.of(NOW.plus(Duration.ofDays(3))), withParent.getNextDueAt());
    assertEquals(Optional.empty(), parentExpired.getNextDueAt());
  }

  @Test
  void overwriteThatDeletedDataFilesRemovesRows() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    Snapshot overwrite =
        Snapshot.builder()
            .snapshotId(2)
            .parentId(Optional.of(1L))
            .committedAt(NOW.minus(Duration.ofDays(1)))
            .operation(Optional.of("overwrite"))
            .deletedDataFiles(3)
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(append(1, Optional.empty(), replaced), overwrite), List.of(main(2)), Map.of());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
  }

  @Test
  void mergeOnReadDeleteRemovesRows() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    Snapshot positionDelete =
        Snapshot.builder()
            .snapshotId(2)
            .parentId(Optional.of(1L))
            .committedAt(NOW.minus(Duration.ofDays(1)))
            .operation(Optional.of("overwrite"))
            .addedDeleteFiles(1)
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(append(1, Optional.empty(), replaced), positionDelete),
            List.of(main(2)),
            Map.of());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
  }

  @Test
  void compactionRemovesNoRows() {
    Snapshot compaction =
        Snapshot.builder()
            .snapshotId(2)
            .parentId(Optional.of(1L))
            .committedAt(NOW.minus(Duration.ofDays(1)))
            .operation(Optional.of("replace"))
            .deletedDataFiles(3)
            .build();

    SnapshotExpirationAssessment assessment =
        assess(
            List.of(append(1, Optional.empty(), NOW.minus(Duration.ofDays(4))), compaction),
            List.of(main(2)),
            Map.of());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void malformedPoliciesUseJobDefaults() {
    SnapshotExpirationPolicy policy =
        SnapshotExpirationPolicy.fromTableProperties(Map.of("policies", "{not json"));

    assertEquals(Duration.ofDays(3), policy.getMaxSnapshotAge());
    assertEquals(Optional.empty(), policy.getMaxVersions());
    assertEquals(Optional.empty(), policy.getMaxRefAge());
    assertEquals(1, policy.getMinSnapshotsToKeep());
  }

  private static SnapshotExpirationAssessment assess(
      List<Snapshot> snapshots, List<SnapshotRef> refs, Map<String, String> tableProperties) {
    return SnapshotExpirationAssessment.assess(
        TableStatsDto.builder()
            .snapshots(snapshots)
            .refs(refs)
            .tableProperties(tableProperties)
            .build(),
        NOW);
  }

  private static Snapshot append(long snapshotId, Optional<Long> parentId, Instant committedAt) {
    return Snapshot.builder()
        .snapshotId(snapshotId)
        .parentId(parentId)
        .committedAt(committedAt)
        .operation(Optional.of("append"))
        .build();
  }

  private static Snapshot delete(long snapshotId, Optional<Long> parentId, Instant committedAt) {
    return Snapshot.builder()
        .snapshotId(snapshotId)
        .parentId(parentId)
        .committedAt(committedAt)
        .operation(Optional.of("delete"))
        .build();
  }

  private static SnapshotRef main(long snapshotId) {
    return SnapshotRef.builder()
        .name("main")
        .snapshotId(snapshotId)
        .branch(true)
        .maxRefAgeMillis(Optional.empty())
        .maxSnapshotAgeMillis(Optional.empty())
        .minSnapshotsToKeep(Optional.empty())
        .build();
  }

  private static SnapshotRef tag(String name, long snapshotId) {
    return SnapshotRef.builder()
        .name(name)
        .snapshotId(snapshotId)
        .branch(false)
        .maxRefAgeMillis(Optional.empty())
        .maxSnapshotAgeMillis(Optional.empty())
        .minSnapshotsToKeep(Optional.empty())
        .build();
  }
}
