# Java namespace metadata

Use the Iceberg 1.5 `OpenHouseCatalog` to manage optional database-level properties through
Iceberg's `SupportsNamespaces` API. To read namespace properties, call `loadNamespaceMetadata`.
Table properties are stored and read separately.

## Which value applies to a table?

For each key, the table value wins. The database supplies a default only if the table
does not set that key. An empty string is a value: remove the table key to inherit again.

```java
Optional<String> value = catalog.getEffectiveTableProperty(tableId, key);
```

This overload accepts ordinary table identifiers such as `sales.orders`. It rejects identifiers
without a one-level database namespace, including `sales.orders.snapshots`, with a
`ValidationException` before loading table or namespace metadata.

If you already have both property maps, use the same rule without making a request:

```java
Optional<String> value =
    OpenHouseCatalog.getEffectiveTableProperty(tableProperties, databaseProperties, key);
```

For example, when the stats analyzer is enabled, `maintenance.optimizer.stats.enabled`
determines which tables are eligible for collection:

| Table value | Database value | Effective value | Stats collection |
|---|---|---|---|
| `"false"` | `"true"` | `"false"` | Off for this table |
| `"true"` | `"false"` or unset | `"true"` | On for this table |
| Unset | `"true"` | `"true"` | On by inheritance |
| Unset | `"false"` | `"false"` | Off by inheritance |
| Unset | Unset | `Optional.empty()` | Off |

A database without namespace metadata counts as unset. A failed read is an error, not
an empty value. Changing a database default affects tables that inherit that key; tables
with their own value keep it.

## Supported operations

| Catalog operation | Behavior |
|---|---|
| `createNamespace(namespace)` | Creates metadata with an empty property map. |
| `createNamespace(namespace, properties)` | Creates metadata with the supplied properties. |
| `loadNamespaceMetadata(namespace)` | Returns an immutable property map. Missing metadata throws `NoSuchNamespaceException`. |
| `setProperties(namespace, updates)` | Applies sparse updates and returns whether the service acknowledged an updated key. |
| `removeProperties(namespace, removals)` | Removes requested keys and returns whether any key was removed. |
| `dropNamespace(namespace)` | Deletes the namespace metadata and leaves tables and views intact. Returns `true` on deletion or `false` if the metadata was absent. |

Namespace names contain one level with 1 to 128 letters, digits, or underscores. Lookup is
case-insensitive, while responses retain the spelling used at creation. Omitted or null property
maps are returned as empty maps.

Updates preserve unspecified keys. Removing only keys that are already absent returns `false`.

## Permissions and failures

Create, update, remove, and drop require `SYSTEM_ADMIN`. Loading metadata requires
`GET_TABLE_METADATA`.

Recognized service rejections map to the Iceberg exceptions callers already use:

| Result | Exception |
|---|---|
| Invalid namespace or property request | `ValidationException` |
| Missing metadata during load or update | `NoSuchNamespaceException` |
| Duplicate create | `AlreadyExistsException` |
| Concurrent update or drop | `CommitFailedException` |
| Authentication required | `NotAuthorizedException` |
| Insufficient permission | `ForbiddenException` |
| Other transport or service failure | `RESTException` |

A missing route can also return 404. During rollout, verify that
requests reach the matching Tables Service and HouseTables namespace routes before treating
`NoSuchNamespaceException` or a `false` drop result as proof of absence or retrying a write.

## Operational behavior

Loading namespace metadata waits up to 30 seconds. Creating or dropping metadata and setting or
removing properties wait up to 60 seconds. Each of these operations makes one request.
Interruption cancels the pending request and restores the thread's interrupted status.

A failed mutation may have committed even when the response was lost. Load the current metadata
and compare it with the intended change before submitting another write.

`listNamespaces()` lists namespaces derived from tables, so an empty namespace with metadata
may be absent from the list. `namespaceExists()` remains unsupported.

## Enable optimizer stats collection for a database

Set `maintenance.optimizer.stats.enabled=true` on the database to opt its tables into
scheduled collection. The optimizer treats `"true"` in any letter case as enabled;
all other values are off. Changes apply to
future scheduling decisions for tables already known to the optimizer, not to queued jobs.

Configure `optimizer.catalog.uri` in both the optimizer service and the standalone analyzer.
It is the catalog's Tables Service URL for both table and namespace requests. Use
`optimizer.catalog.auth-token` and `optimizer.catalog.trust-store` when needed. The catalog
identity needs `GET_TABLE_METADATA` to read database defaults. Without a readable default, only
explicit table settings apply. Allow up to one minute for a default change to become visible
to the analyzer. The analyzer caches only the stats setting, with at most 4,096 database entries.
If `analyzer.stats.enabled=false`, collection stays off regardless of either value.

## Version and deployment

Deploy the HouseTables and Tables Service namespace APIs before deploying the Iceberg 1.5 client.
