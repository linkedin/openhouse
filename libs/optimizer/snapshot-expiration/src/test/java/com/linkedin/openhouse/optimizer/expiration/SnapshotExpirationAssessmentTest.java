package com.linkedin.openhouse.optimizer.expiration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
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
            Arrays.asList(snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(30)))),
            main(1),
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void appendOnlyTableIsDormantHoweverOldItsSnapshots() {
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(30))),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(20))),
                snapshot(3, Optional.of(2L), NOW.minus(Duration.ofHours(1)))),
            main(3),
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
    assertFalse(assessment.isRetainedDeletes());
  }

  @Test
  void snapshotBeforeADeleteIsDueFromWhenItAgedOut() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), replaced),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(1)))),
            main(2),
            props());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
    assertTrue(assessment.isRetainedDeletes());
  }

  @Test
  void onlySnapshotsBeforeTheDeleteCount() {
    Instant beforeDelete = NOW.minus(Duration.ofDays(1));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), beforeDelete),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(20))),
                snapshot(3, Optional.of(2L), NOW.minus(Duration.ofHours(10))),
                snapshot(4, Optional.of(3L), NOW)),
            main(4),
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(beforeDelete.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void tableReplaceExposesEverySnapshotBeforeIt() {
    Instant firstBeforeReplace = NOW.minus(Duration.ofDays(5));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), firstBeforeReplace),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(4))),
                snapshot(3, Optional.empty(), NOW.minus(Duration.ofHours(1)))),
            main(3),
            props());

    assertEquals(
        Optional.of(firstBeforeReplace.plus(Duration.ofDays(3))), assessment.getExpirableSince());
    assertTrue(assessment.isRetainedDeletes());
  }

  @Test
  void historyPolicyAgeReplacesDefault() {
    Instant replaced = NOW.minus(Duration.ofHours(30));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), replaced), deletingSnapshot(2, Optional.of(1L), NOW)),
            main(2),
            props("policies", "{\"history\":{\"maxAge\":\"24\",\"granularity\":\"HOUR\"}}"));

    assertEquals(Optional.of(replaced.plus(Duration.ofHours(24))), assessment.getExpirableSince());
  }

  @Test
  void minimumSnapshotsKeptOnMainLeaveQuietTableDormant() {
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(9)))),
            main(2),
            props("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
    assertTrue(assessment.isRetainedDeletes());
  }

  @Test
  void mainsOwnMinimumSnapshotsReplacesTheTables() {
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            TableSnapshots.Reference.builder()
                .name("main")
                .snapshotId(2)
                .branch(true)
                .minSnapshotsToKeep(Optional.of(2))
                .build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(9)))),
            references,
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
    assertTrue(assessment.isRetainedDeletes());
  }

  @Test
  void tagOnASnapshotBeforeADeleteIsDueWhenTheTagAgesOut() {
    Instant tagged = NOW.minus(Duration.ofDays(5));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(2).get(0), TableSnapshots.Reference.builder().name("audit").snapshotId(1).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), tagged),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            references,
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(tagged.plus(Duration.ofDays(7))), assessment.getNextDueAt());
  }

  @Test
  void tagPastTableRefAgeIsDue() {
    Instant tagged = NOW.minus(Duration.ofDays(6));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(2).get(0), TableSnapshots.Reference.builder().name("audit").snapshotId(1).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), tagged),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            references,
            props("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(5).toMillis())));

    assertEquals(Optional.of(tagged.plus(Duration.ofDays(5))), assessment.getExpirableSince());
  }

  @Test
  void droppedTagLeavesItsSnapshotUntilTheSnapshotAgesOut() {
    Instant tagged = NOW.minus(Duration.ofDays(2));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(2).get(0), TableSnapshots.Reference.builder().name("audit").snapshotId(1).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), tagged),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            references,
            props("history.expire.max-ref-age-ms", String.valueOf(Duration.ofDays(1).toMillis())));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(tagged.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void staleTagOnAppendOnlyHistoryIsNotWork() {
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(2).get(0), TableSnapshots.Reference.builder().name("audit").snapshotId(1).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(30))),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            references,
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.empty(), assessment.getNextDueAt());
  }

  @Test
  void branchOwnRefAgeReplacesTheTables() {
    Instant branched = NOW.minus(Duration.ofDays(5));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(2).get(0),
            TableSnapshots.Reference.builder()
                .name("audit")
                .snapshotId(1)
                .branch(true)
                .maxRefAgeMillis(Optional.of(Duration.ofDays(4).toMillis()))
                .build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), branched),
                deletingSnapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(1)))),
            references,
            props());

    assertEquals(Optional.of(branched.plus(Duration.ofDays(4))), assessment.getExpirableSince());
  }

  @Test
  void branchOwnSnapshotAgeKeepsItsSnapshotsBeforeADelete() {
    Instant beforeDelete = NOW.minus(Duration.ofDays(5));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(1).get(0),
            TableSnapshots.Reference.builder()
                .name("audit")
                .snapshotId(3)
                .branch(true)
                .maxRefAgeMillis(Optional.of(Duration.ofDays(60).toMillis()))
                .maxSnapshotAgeMillis(Optional.of(Duration.ofDays(30).toMillis()))
                .build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                snapshot(2, Optional.of(1L), beforeDelete),
                deletingSnapshot(3, Optional.of(2L), NOW.minus(Duration.ofDays(4)))),
            references,
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(beforeDelete.plus(Duration.ofDays(30))), assessment.getNextDueAt());
  }

  @Test
  void branchMinimumKeepsASnapshotBeforeADeleteUntilTheBranchIsDropped() {
    Instant branchDelete = NOW.minus(Duration.ofDays(4));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(1).get(0),
            TableSnapshots.Reference.builder().name("audit").snapshotId(3).branch(true).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(10))),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofDays(5))),
                deletingSnapshot(3, Optional.of(2L), branchDelete)),
            references,
            props("history.expire.min-snapshots-to-keep", "2"));

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertEquals(Optional.of(branchDelete.plus(Duration.ofDays(7))), assessment.getNextDueAt());
  }

  @Test
  void versionLimitMakesSnapshotsBeforeADeleteDueWhenTheLimitWasExceeded() {
    Instant third = NOW.minus(Duration.ofHours(2));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofHours(4))),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(3))),
                snapshot(3, Optional.of(2L), third),
                deletingSnapshot(4, Optional.of(3L), NOW.minus(Duration.ofHours(1)))),
            main(4),
            props("policies", "{\"history\":{\"versions\":2}}"));

    assertEquals(Optional.of(third), assessment.getExpirableSince());
  }

  @Test
  void versionLimitKeepsTheNewestVersionsOfEveryBranch() {
    Instant branchDelete = NOW.minus(Duration.ofHours(1));
    Instant branchBeforeDelete = NOW.minus(Duration.ofHours(2));
    List<TableSnapshots.Reference> references =
        Arrays.asList(
            main(3).get(0),
            TableSnapshots.Reference.builder().name("audit").snapshotId(5).branch(true).build());

    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofHours(5))),
                snapshot(2, Optional.of(1L), NOW.minus(Duration.ofHours(4))),
                snapshot(3, Optional.of(2L), NOW.minus(Duration.ofHours(3))),
                snapshot(4, Optional.of(1L), branchBeforeDelete),
                deletingSnapshot(5, Optional.of(4L), branchDelete)),
            references,
            props("policies", "{\"history\":{\"versions\":2}}"));

    assertEquals(Optional.of(branchDelete), assessment.getExpirableSince());
    assertEquals(
        Optional.of(branchBeforeDelete.plus(Duration.ofDays(3))), assessment.getNextDueAt());
  }

  @Test
  void versionLimitMakesASnapshotOffEveryBranchDueFromCreation() {
    Instant rolledBack = NOW.minus(Duration.ofHours(3));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofHours(4))),
                snapshot(2, Optional.of(1L), rolledBack),
                deletingSnapshot(3, Optional.of(2L), NOW.minus(Duration.ofHours(2)))),
            main(1),
            props("policies", "{\"history\":{\"versions\":1}}"));

    assertEquals(Optional.of(rolledBack), assessment.getExpirableSince());
  }

  @Test
  void retainedDeletesNeedTheReplacedSnapshotStillPresent() {
    List<TableSnapshots.Snapshot> withParent =
        Arrays.asList(
            snapshot(1, Optional.empty(), NOW), deletingSnapshot(2, Optional.of(1L), NOW));
    List<TableSnapshots.Snapshot> parentExpired =
        Arrays.asList(deletingSnapshot(2, Optional.of(1L), NOW));

    assertTrue(assess(withParent, main(2), props()).isRetainedDeletes());
    assertFalse(assess(parentExpired, main(2), props()).isRetainedDeletes());
  }

  @Test
  void overwriteThatDeletedDataFilesRemovesRows() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), replaced),
                TableSnapshots.Snapshot.builder()
                    .id(2)
                    .parentId(Optional.of(1L))
                    .createdAt(NOW.minus(Duration.ofDays(1)))
                    .operation(Optional.of("overwrite"))
                    .summary(Collections.singletonMap("deleted-data-files", "3"))
                    .build()),
            main(2),
            props());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
  }

  @Test
  void mergeOnReadDeleteRemovesRows() {
    Instant replaced = NOW.minus(Duration.ofDays(4));
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), replaced),
                TableSnapshots.Snapshot.builder()
                    .id(2)
                    .parentId(Optional.of(1L))
                    .createdAt(NOW.minus(Duration.ofDays(1)))
                    .operation(Optional.of("overwrite"))
                    .summary(Collections.singletonMap("added-position-deletes", "10"))
                    .build()),
            main(2),
            props());

    assertEquals(Optional.of(replaced.plus(Duration.ofDays(3))), assessment.getExpirableSince());
  }

  @Test
  void compactionRemovesNoRows() {
    SnapshotExpirationAssessment assessment =
        assess(
            Arrays.asList(
                snapshot(1, Optional.empty(), NOW.minus(Duration.ofDays(4))),
                TableSnapshots.Snapshot.builder()
                    .id(2)
                    .parentId(Optional.of(1L))
                    .createdAt(NOW.minus(Duration.ofDays(1)))
                    .operation(Optional.of("replace"))
                    .summary(Collections.singletonMap("deleted-data-files", "3"))
                    .build()),
            main(2),
            props());

    assertEquals(Optional.empty(), assessment.getExpirableSince());
    assertFalse(assessment.isRetainedDeletes());
  }

  @Test
  void malformedPoliciesUseJobDefaults() {
    SnapshotExpirationPolicy policy =
        SnapshotExpirationPolicy.fromTableProperties(props("policies", "{not json"));

    assertEquals(Duration.ofDays(3), policy.getMaxSnapshotAge());
    assertEquals(0, policy.getMaxVersions());
    assertEquals(Duration.ofDays(7), policy.getMaxRefAge());
    assertEquals(1, policy.getMinSnapshotsToKeep());
  }

  private static SnapshotExpirationAssessment assess(
      List<TableSnapshots.Snapshot> snapshots,
      List<TableSnapshots.Reference> references,
      Map<String, String> properties) {
    return SnapshotExpirationAssessment.assess(
        TableSnapshots.builder()
            .metadataUpdatedAt(NOW)
            .snapshots(snapshots)
            .references(references)
            .properties(properties)
            .build(),
        NOW);
  }

  private static TableSnapshots.Snapshot snapshot(
      long id, Optional<Long> parentId, Instant createdAt) {
    return TableSnapshots.Snapshot.builder()
        .id(id)
        .parentId(parentId)
        .createdAt(createdAt)
        .operation(Optional.of("append"))
        .summary(Collections.emptyMap())
        .build();
  }

  private static TableSnapshots.Snapshot deletingSnapshot(
      long id, Optional<Long> parentId, Instant createdAt) {
    return TableSnapshots.Snapshot.builder()
        .id(id)
        .parentId(parentId)
        .createdAt(createdAt)
        .operation(Optional.of("delete"))
        .summary(Collections.emptyMap())
        .build();
  }

  private static List<TableSnapshots.Reference> main(long snapshotId) {
    return Collections.singletonList(
        TableSnapshots.Reference.builder()
            .name("main")
            .snapshotId(snapshotId)
            .branch(true)
            .build());
  }

  private static Map<String, String> props(String... keyValues) {
    Map<String, String> properties = new HashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      properties.put(keyValues[i], keyValues[i + 1]);
    }
    return properties;
  }
}
