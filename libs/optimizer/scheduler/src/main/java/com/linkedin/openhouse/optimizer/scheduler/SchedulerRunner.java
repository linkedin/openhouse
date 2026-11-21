package com.linkedin.openhouse.optimizer.scheduler;

import com.linkedin.openhouse.optimizer.binpack.Bin;
import com.linkedin.openhouse.optimizer.binpack.BinItem;
import com.linkedin.openhouse.optimizer.binpack.BinPacker;
import com.linkedin.openhouse.optimizer.db.OperationStatus;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.metrics.OperationEventPublisher;
import com.linkedin.openhouse.optimizer.model.OperationEventDto;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import com.linkedin.openhouse.optimizer.scheduler.account.AccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Pageable;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

/**
 * Generic scheduler. Operation types are registered at construction via {@link #registerOperation},
 * which returns a new instance with the additional entry — the registry is immutable, so the bean
 * Spring publishes is the fully-registered runner produced in {@link
 * com.linkedin.openhouse.optimizer.scheduler.config.SchedulerConfig}. For each registered type the
 * runner:
 *
 * <ol>
 *   <li>Reads PENDING rows from MySQL.
 *   <li>For each {@code tableUuid}, picks the oldest PENDING row to schedule and the rest to cancel
 *       — both lists derived independently from the same grouping.
 *   <li>Cancels the duplicate rows; loads stats for the rows to schedule.
 *   <li>Hands the (operations, stats) pair to the {@link BinPacker} and receives one grouping per
 *       batch.
 *   <li>Wraps each grouping into a {@link Bin} tagged with the operation type and schedules it
 *       (claim CAS, narrow to claimed, launch, record).
 * </ol>
 *
 * <p>The runner is operation-agnostic. All IO and the claim/launch/mark lifecycle live here; the
 * only per-operation knowledge in the module is the {@link BinPacker} the caller registers.
 */
@Slf4j
public class SchedulerRunner {

  private static final String TABLE_CREATOR_PROPERTY = "openhouse.tableCreator";

  private final TableOperationsRepository operationsRepo;
  private final TableStatsRepository statsRepo;
  private final JobsServiceClient jobsClient;
  private final AccountResolver accountResolver;
  private final String resultsEndpoint;
  private final Map<OperationTypeDto, BinPacker> registry;
  private final OperationEventPublisher eventPublisher;
  private final String clusterId;

  public SchedulerRunner(
      TableOperationsRepository operationsRepo,
      TableStatsRepository statsRepo,
      JobsServiceClient jobsClient,
      AccountResolver accountResolver,
      String resultsEndpoint) {
    this(
        operationsRepo,
        statsRepo,
        jobsClient,
        accountResolver,
        resultsEndpoint,
        OperationEventPublisher.NOOP,
        "default");
  }

  public SchedulerRunner(
      TableOperationsRepository operationsRepo,
      TableStatsRepository statsRepo,
      JobsServiceClient jobsClient,
      AccountResolver accountResolver,
      String resultsEndpoint,
      OperationEventPublisher eventPublisher,
      String clusterId) {
    this(
        operationsRepo,
        statsRepo,
        jobsClient,
        accountResolver,
        resultsEndpoint,
        eventPublisher,
        clusterId,
        Map.of());
  }

  private SchedulerRunner(
      TableOperationsRepository operationsRepo,
      TableStatsRepository statsRepo,
      JobsServiceClient jobsClient,
      AccountResolver accountResolver,
      String resultsEndpoint,
      OperationEventPublisher eventPublisher,
      String clusterId,
      Map<OperationTypeDto, BinPacker> registry) {
    this.operationsRepo = operationsRepo;
    this.statsRepo = statsRepo;
    this.jobsClient = jobsClient;
    this.accountResolver = accountResolver;
    this.resultsEndpoint = resultsEndpoint;
    this.eventPublisher = eventPublisher != null ? eventPublisher : OperationEventPublisher.NOOP;
    this.clusterId = clusterId != null ? clusterId : "default";
    this.registry = registry;
  }

  /**
   * Return a new {@link SchedulerRunner} whose registry is this one's plus {@code (type, packer)}.
   * If {@code type} was already registered, the new entry replaces the prior one. Pure: the
   * receiver is unchanged.
   */
  public SchedulerRunner registerOperation(OperationTypeDto type, BinPacker packer) {
    HashMap<OperationTypeDto, BinPacker> next = new HashMap<>(registry);
    next.put(type, packer);
    return new SchedulerRunner(
        operationsRepo,
        statsRepo,
        jobsClient,
        accountResolver,
        resultsEndpoint,
        eventPublisher,
        clusterId,
        Map.copyOf(next));
  }

  public Set<OperationTypeDto> getRegisteredOperationTypes() {
    return registry.keySet();
  }

  public void schedule(OperationTypeDto type) {
    schedule(type, Optional.empty(), Optional.empty());
  }

  public void schedule(
      OperationTypeDto type, Optional<String> databaseName, Optional<String> tableName) {
    Comparator<TableOperationsRow> oldestFirst =
        Comparator.comparing(TableOperationsRow::getCreatedAt)
            .thenComparing(TableOperationsRow::getId);

    // Per tableUuid, the oldest row (lex-tiebreak on id) is the one we schedule; any others are
    // duplicates we cancel. Both lists are derived independently from the same grouping —
    // scheduling does not wait on cancellation and is not predicated on its outcome.
    Map<String, List<TableOperationsRow>> byTableUuid =
        operationsRepo
            .find(
                Optional.of(type.toDb()),
                Optional.of(OperationStatus.PENDING),
                Optional.empty(),
                databaseName,
                tableName,
                Optional.empty(),
                Optional.empty(),
                Pageable.unpaged())
            .stream()
            .collect(Collectors.groupingBy(TableOperationsRow::getTableUuid));

    // Cancel the duplicate-per-tableUuid rows as the terminal side effect of the dedup pipeline.
    // The collectingAndThen finisher short-circuits the IN () clause that Hibernate will not run.
    byTableUuid.values().stream()
        .filter(rows -> rows.size() > 1)
        .flatMap(rows -> rows.stream().sorted(oldestFirst).skip(1))
        .map(TableOperationsRow::getId)
        .collect(
            Collectors.collectingAndThen(
                Collectors.toList(),
                ids -> {
                  if (!ids.isEmpty()) {
                    operationsRepo.cancel(ids);
                  }
                  return null;
                }));
    // Read stats, bin pack, and schedule the operations per bin.
    Optional.ofNullable(registry.get(type))
        .ifPresent(
            packer -> {
              Map<String, TableStatsDto> statsByTableUuid =
                  statsRepo.findAllById(byTableUuid.keySet()).stream()
                      .collect(
                          Collectors.toMap(TableStatsRow::getTableUuid, TableStatsDto::fromRow));
              List<TableOperationDto> operations =
                  byTableUuid.values().stream()
                      .map(rows -> rows.stream().min(oldestFirst).orElseThrow())
                      .map(TableOperationDto::fromRow)
                      .collect(Collectors.toList());
              Map<String, TableOperationDto> opsById =
                  operations.stream().collect(Collectors.toMap(TableOperationDto::getId, op -> op));
              groupOperations(operations, statsByTableUuid)
                  .forEach(
                      (group, groupedOperations) ->
                          packer
                              .pack(groupedOperations, statsByTableUuid)
                              .forEach(items -> scheduleBin(new Bin(type, items), group, opsById)));
            });
  }

  private Map<SchedulingGroup, List<TableOperationDto>> groupOperations(
      List<TableOperationDto> operations, Map<String, TableStatsDto> statsByTableUuid) {
    Map<SchedulingGroup, List<TableOperationDto>> groups = new HashMap<>();
    for (TableOperationDto operation : operations) {
      TableStatsDto stats = statsByTableUuid.get(operation.getTableUuid());
      if (stats == null) {
        log.warn("Skipping operation {}: missing table stats", operation.getId());
        continue;
      }
      String creator = stats.getTableProperties().get(TABLE_CREATOR_PROPERTY);
      if (!StringUtils.hasText(creator)) {
        log.warn("Skipping operation {}: missing {}", operation.getId(), TABLE_CREATOR_PROPERTY);
        continue;
      }
      String account = accountResolver.resolve(creator);
      if (!StringUtils.hasText(account)) {
        log.warn("Skipping operation {}: creator resolved to an empty account", operation.getId());
        continue;
      }
      groups
          .computeIfAbsent(
              new SchedulingGroup(operation.getDatabaseName(), account),
              ignored -> new ArrayList<>())
          .add(operation);
    }
    return groups;
  }

  @Value
  private static class SchedulingGroup {
    String databaseName;
    String account;
  }

  /**
   * Claim the bin's operations, narrow to the rows actually owned, launch one batched Spark job for
   * the claimed subset, and record its job id — or revert to PENDING if launch failed.
   */
  @Transactional
  void scheduleBin(Bin bin, SchedulingGroup group, Map<String, TableOperationDto> opsById) {
    Instant claimedAt = Instant.now();
    List<BinItem> claimedItems = claim(bin, claimedAt);

    if (claimedItems.isEmpty()) {
      log.info("All rows in bin already claimed by another scheduler instance; skipping");
      return;
    }
    if (claimedItems.size() < bin.getItems().size()) {
      log.info(
          "Partial claim: {} of {} ops in bin claimed; launching job for claimed subset only",
          claimedItems.size(),
          bin.getItems().size());
    }

    List<String> claimedIds =
        claimedItems.stream().map(BinItem::getOperationId).collect(Collectors.toList());
    List<String> claimedTableNames =
        claimedItems.stream().map(BinItem::getFullyQualifiedTableName).collect(Collectors.toList());

    jobsClient
        .launch(
            String.format(
                "batched-%s-%d",
                bin.getOperationType().name().toLowerCase(), claimedAt.toEpochMilli()),
            batchJobType(bin.getOperationType()),
            group.getAccount(),
            claimedTableNames,
            claimedIds,
            resultsEndpoint)
        .ifPresentOrElse(
            jobId -> {
              log.info(
                  "Submitting bin: jobId={} operationType={} database={} account={} tables={}"
                      + " operationIds={}",
                  jobId,
                  bin.getOperationType(),
                  group.getDatabaseName(),
                  group.getAccount(),
                  claimedTableNames,
                  claimedIds);
              // The status stays SCHEDULED. Only job_id changes.
              int updated =
                  operationsRepo.updateBatch(
                      claimedIds,
                      OperationStatus.SCHEDULED,
                      OperationStatus.SCHEDULED,
                      Optional.empty(),
                      Optional.of(jobId));
              log.info(
                  "Submitted job {} for {} tables ({} rows updated with the job id)",
                  jobId,
                  claimedItems.size(),
                  updated);
            },
            () -> {
              int reverted =
                  operationsRepo.updateBatch(
                      claimedIds,
                      OperationStatus.SCHEDULED,
                      OperationStatus.PENDING,
                      Optional.empty(),
                      Optional.empty());
              log.warn(
                  "Job submission failed; reverted {} claimed rows back to PENDING for retry on the"
                      + " next pass",
                  reverted);
              Instant failedAt = Instant.now();
              List<OperationEventDto> launchFailures =
                  claimedIds.stream()
                      .map(opsById::get)
                      .filter(op -> op != null)
                      .map(
                          op ->
                              OperationEventDto.builder()
                                  .cluster(clusterId)
                                  .operationId(op.getId())
                                  .tableUuid(op.getTableUuid())
                                  .databaseName(op.getDatabaseName())
                                  .tableName(op.getTableName())
                                  .operationType(bin.getOperationType().name())
                                  .eventType(OperationEventDto.EventType.LAUNCH_FAILED)
                                  .eventTime(failedAt)
                                  .attempts(op.getAttempts())
                                  .failureReason("Jobs service launch failed")
                                  .build())
                      .collect(Collectors.toList());
              eventPublisher.publish(launchFailures);
            });
  }

  /**
   * Jobs Service job type for a <i>bin</i> of this operation — always the batched variant, since
   * the scheduler only ever submits bin-packed jobs. The Jobs Service names batched types {@code
   * <OPERATION>_BATCH} (e.g. {@code ORPHAN_FILES_DELETION_BATCH}, {@code
   * TABLE_STATS_COLLECTION_BATCH}); the single-table types run only the legacy per-table path.
   */
  private static String batchJobType(OperationTypeDto operationType) {
    return operationType.name() + "_BATCH";
  }

  /**
   * CAS-claim every item in the bin from PENDING to SCHEDULED with {@code claimedAt} as the
   * watermark, then narrow {@link Bin#getItems()} to those rows this caller actually owns. Items
   * lost to a racing scheduler are dropped. Returns the {@link BinItem}s ready for launch.
   */
  private List<BinItem> claim(Bin bin, Instant claimedAt) {
    List<String> ids =
        bin.getItems().stream().map(BinItem::getOperationId).collect(Collectors.toList());
    operationsRepo.updateBatch(
        ids,
        OperationStatus.PENDING,
        OperationStatus.SCHEDULED,
        Optional.of(claimedAt),
        Optional.empty());
    Set<String> claimedIds =
        operationsRepo
            .find(
                Optional.empty(),
                Optional.of(OperationStatus.SCHEDULED),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(claimedAt),
                Optional.of(ids),
                Pageable.unpaged())
            .stream()
            .map(TableOperationsRow::getId)
            .collect(Collectors.toSet());
    return bin.getItems().stream()
        .filter(item -> claimedIds.contains(item.getOperationId()))
        .collect(Collectors.toList());
  }
}
