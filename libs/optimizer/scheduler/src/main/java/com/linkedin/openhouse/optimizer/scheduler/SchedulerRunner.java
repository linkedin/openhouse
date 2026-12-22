package com.linkedin.openhouse.optimizer.scheduler;

import com.linkedin.openhouse.optimizer.binpack.Bin;
import com.linkedin.openhouse.optimizer.binpack.BinItem;
import com.linkedin.openhouse.optimizer.binpack.BinPacker;
import com.linkedin.openhouse.optimizer.db.OperationStatus;
import com.linkedin.openhouse.optimizer.db.TableOperationsRow;
import com.linkedin.openhouse.optimizer.db.TableStatsRow;
import com.linkedin.openhouse.optimizer.model.OperationTypeDto;
import com.linkedin.openhouse.optimizer.model.TableOperationDto;
import com.linkedin.openhouse.optimizer.model.TableStatsDto;
import com.linkedin.openhouse.optimizer.repository.TableOperationsRepository;
import com.linkedin.openhouse.optimizer.repository.TableStatsRepository;
import com.linkedin.openhouse.optimizer.scheduler.account.AccountResolver;
import com.linkedin.openhouse.optimizer.scheduler.client.JobsServiceClient;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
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

  /**
   * Operation types whose jobs launch under one fixed account instead of the table creator's, so a
   * table without {@value #TABLE_CREATOR_PROPERTY} is still scheduled.
   */
  private final Map<OperationTypeDto, String> launchAccounts;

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
        Map.of(),
        Map.of());
  }

  private SchedulerRunner(
      TableOperationsRepository operationsRepo,
      TableStatsRepository statsRepo,
      JobsServiceClient jobsClient,
      AccountResolver accountResolver,
      String resultsEndpoint,
      Map<OperationTypeDto, BinPacker> registry,
      Map<OperationTypeDto, String> launchAccounts) {
    this.operationsRepo = operationsRepo;
    this.statsRepo = statsRepo;
    this.jobsClient = jobsClient;
    this.accountResolver = accountResolver;
    this.resultsEndpoint = resultsEndpoint;
    this.registry = registry;
    this.launchAccounts = launchAccounts;
  }

  /**
   * Return a new {@link SchedulerRunner} whose registry is this one's plus {@code (type, packer)}.
   * If {@code type} was already registered, the new entry replaces the prior one. Pure: the
   * receiver is unchanged.
   */
  public SchedulerRunner registerOperation(OperationTypeDto type, BinPacker packer) {
    HashMap<OperationTypeDto, BinPacker> next = new HashMap<>(registry);
    next.put(type, packer);
    HashMap<OperationTypeDto, String> nextAccounts = new HashMap<>(launchAccounts);
    nextAccounts.remove(type);
    return new SchedulerRunner(
        operationsRepo,
        statsRepo,
        jobsClient,
        accountResolver,
        resultsEndpoint,
        Map.copyOf(next),
        Map.copyOf(nextAccounts));
  }

  /**
   * Like {@link #registerOperation(OperationTypeDto, BinPacker)}, but every job of {@code type}
   * launches under {@code launchAccount} rather than the account resolved from each table's
   * creator.
   */
  public SchedulerRunner registerOperation(
      OperationTypeDto type, BinPacker packer, String launchAccount) {
    if (!StringUtils.hasText(launchAccount)) {
      throw new IllegalArgumentException("A launch account is required for " + type);
    }
    SchedulerRunner registered = registerOperation(type, packer);
    HashMap<OperationTypeDto, String> nextAccounts = new HashMap<>(registered.launchAccounts);
    nextAccounts.put(type, launchAccount);
    return new SchedulerRunner(
        operationsRepo,
        statsRepo,
        jobsClient,
        accountResolver,
        resultsEndpoint,
        registered.registry,
        Map.copyOf(nextAccounts));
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
              groupOperations(
                      operations, statsByTableUuid, Optional.ofNullable(launchAccounts.get(type)))
                  .forEach(
                      (group, groupedOperations) ->
                          packer
                              .pack(groupedOperations, statsByTableUuid)
                              .forEach(items -> scheduleBin(new Bin(type, items), group)));
            });
  }

  private Map<SchedulingGroup, List<TableOperationDto>> groupOperations(
      List<TableOperationDto> operations,
      Map<String, TableStatsDto> statsByTableUuid,
      Optional<String> launchAccount) {
    return operations.stream()
        .flatMap(
            operation -> {
              Optional<TableStatsDto> stats =
                  Optional.ofNullable(statsByTableUuid.get(operation.getTableUuid()));
              if (stats.isEmpty()) {
                log.warn("Skipping operation {}: missing table stats", operation.getId());
                return Stream.empty();
              }
              return launchAccount.or(() -> creatorAccount(operation, stats.get()))
                  .map(
                      account ->
                          Map.entry(
                              new SchedulingGroup(operation.getDatabaseName(), account), operation))
                  .stream();
            })
        .collect(
            Collectors.groupingBy(
                Map.Entry::getKey, Collectors.mapping(Map.Entry::getValue, Collectors.toList())));
  }

  /** The account resolved from the table's creator; empty, with a log line, when there is none. */
  private Optional<String> creatorAccount(TableOperationDto operation, TableStatsDto stats) {
    String creator = stats.getTableProperties().get(TABLE_CREATOR_PROPERTY);
    if (!StringUtils.hasText(creator)) {
      log.warn("Skipping operation {}: missing {}", operation.getId(), TABLE_CREATOR_PROPERTY);
      return Optional.empty();
    }
    String account = accountResolver.resolve(creator);
    if (!StringUtils.hasText(account)) {
      log.warn("Skipping operation {}: creator resolved to an empty account", operation.getId());
      return Optional.empty();
    }
    return Optional.of(account);
  }

  @Value
  private static class SchedulingGroup {
    String databaseName;
    String account;
  }

  /**
   * Claim the bin's operations, narrow to the rows actually owned, launch one batched Spark job for
   * the claimed subset, and mark SCHEDULED — or revert to PENDING if launch failed.
   */
  @Transactional
  void scheduleBin(Bin bin, SchedulingGroup group) {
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
              int updated =
                  operationsRepo.updateBatch(
                      claimedIds,
                      OperationStatus.SCHEDULING,
                      OperationStatus.SCHEDULED,
                      Optional.empty(),
                      Optional.of(jobId));
              log.info(
                  "Submitted job {} for {} tables ({} rows marked SCHEDULED)",
                  jobId,
                  claimedItems.size(),
                  updated);
            },
            () -> {
              int reverted =
                  operationsRepo.updateBatch(
                      claimedIds,
                      OperationStatus.SCHEDULING,
                      OperationStatus.PENDING,
                      Optional.empty(),
                      Optional.empty());
              log.warn(
                  "Job submission failed; reverted {} claimed rows back to PENDING for retry on the"
                      + " next pass",
                  reverted);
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
   * CAS-claim every item in the bin from PENDING to SCHEDULING with {@code claimedAt} as the
   * watermark, then narrow {@link Bin#getItems()} to those rows this caller actually owns. Items
   * lost to a racing scheduler are dropped. Returns the {@link BinItem}s ready for launch.
   */
  private List<BinItem> claim(Bin bin, Instant claimedAt) {
    List<String> ids =
        bin.getItems().stream().map(BinItem::getOperationId).collect(Collectors.toList());
    operationsRepo.updateBatch(
        ids,
        OperationStatus.PENDING,
        OperationStatus.SCHEDULING,
        Optional.of(claimedAt),
        Optional.empty());
    Set<String> claimedIds =
        operationsRepo
            .find(
                Optional.empty(),
                Optional.of(OperationStatus.SCHEDULING),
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
