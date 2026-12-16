package com.linkedin.openhouse.internal.catalog;

/** Constants used across service and catalog layer. */
public final class CatalogConstants {
  public static final String ENTITY_TYPE_TABLE = "TABLE";
  public static final String ENTITY_TYPE_VIEW = "VIEW";
  public static final String SNAPSHOTS_JSON_KEY = "snapshotsJsonToBePut";
  public static final String SNAPSHOTS_REFS_KEY = "snapshotsRefs";
  public static final String INTERMEDIATE_SCHEMAS_KEY = "newIntermediateSchemas";
  /** Schemas a replica commit adds, each kept at the schema-id the source assigned it. */
  public static final String REPLICA_SCHEMAS_KEY = "openhouse.replicaSchemas";
  /** Source's current schema-id for a replica commit; already present or one of the added ones. */
  public static final String REPLICA_CURRENT_SCHEMA_ID_KEY = "openhouse.replicaCurrentSchemaId";

  public static final String SORT_ORDER_KEY = "sortOrder";
  public static final String IS_STAGE_CREATE_KEY = "isStageCreate";
  public static final String IS_STAGE_REPLACE_KEY = "isStageReplace";
  public static final String IS_REPLACE_COMMIT_KEY = "isReplaceCommit";
  public static final String OPENHOUSE_TABLE_VERSION = "openhouse.tableVersion";
  public static final String OPENHOUSE_UUID_KEY = "openhouse.tableUUID";
  public static final String OPENHOUSE_TABLEID_KEY = "openhouse.tableId";
  public static final String OPENHOUSE_DATABASEID_KEY = "openhouse.databaseId";
  public static final String OPENHOUSE_IS_TABLE_REPLICATED_KEY = "openhouse.isTableReplicated";
  public static final String OPENHOUSE_TABLEURI_KEY = "openhouse.tableUri";
  public static final String OPENHOUSE_CLUSTERID_KEY = "openhouse.clusterId";
  public static final String INITIAL_VERSION = "INITIAL_VERSION";
  public static final String LAST_UPDATED_MS = "last-updated-ms";
  public static final String TRANSIENT_RESTORE_PREFIX = "__transient_restore_";
  public static final String TRANSIENT_ADDED_PREFIX = "__transient_added_";
  public static final String APPENDED_SNAPSHOTS = "appended_snapshots";
  public static final String STAGED_SNAPSHOTS = "staged_snapshots";
  public static final String CHERRY_PICKED_SNAPSHOTS = "cherry_picked_snapshots";
  public static final String DELETED_SNAPSHOTS = "deleted_snapshots";

  /** Used to uniquely identify an update towards a table from user side. */
  public static final String COMMIT_KEY = "commitKey";

  public static final String CONDITIONAL_LOCK_KEY = "openhouse.internal.conditional-lock";

  public static final String EVOLVED_SCHEMA_KEY = "evolved.table.schema";

  public static final String RTAS_ENABLED_TABLE_PROP = "replace.enabled";

  public static final String RTAS_PARTITION_COLUMN_DROP_ENABLED_TABLE_PROP =
      "replace.partition-column-drop.enabled";

  public static final String WAP_ENABLED_TABLE_PROP = "write.wap.enabled";

  public static final String FEATURE_COMPATIBILITY_VALIDATION_DISABLED_TABLE_PROP =
      "feature.compatibility.validation.disabled";

  static final String FEATURE_TOGGLE_STOP_CREATE = "stop_create";

  static final String CLIENT_TABLE_SCHEMA = "client.table.schema";

  private CatalogConstants() {
    // Noop
  }
}
