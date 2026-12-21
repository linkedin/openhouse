# Java namespace metadata

Use the Iceberg 1.5 `OpenHouseCatalog` to manage optional database-level properties through
Iceberg's `SupportsNamespaces` API. To read namespace properties, call `findNamespaceMetadata`.
It returns `Optional.empty()` for missing metadata and declares read failures with the checked
`NamespaceMetadataReadException`. `loadNamespaceMetadata` implements Iceberg's
`SupportsNamespaces` contract and throws Iceberg exceptions instead. Table properties are stored
and read separately.

## Which value applies to a table?

Database properties do not change table properties. A reader that calls
`effectiveTableProperty` uses the table value for a key, otherwise the database value. An
empty string is a value: remove the table key to inherit again. The optimizer stats opt-in,
described under "Enable optimizer stats collection for a database," is currently the only
such reader.

Apply the rule to properties that are already loaded. It performs no I/O:

```java
Map<String, String> databaseProperties =
    catalog.findNamespaceMetadata(tableId.namespace()).orElse(Collections.emptyMap());
Optional<String> value =
    OpenHouseCatalog.effectiveTableProperty(table.properties(), databaseProperties, key);
```

A database without namespace metadata counts as unset.

## Supported operations

| Catalog operation | Behavior |
|---|---|
| `createNamespace(namespace)` | Creates metadata with an empty property map. |
| `createNamespace(namespace, properties)` | Creates metadata with the supplied properties. |
| `loadNamespaceMetadata(namespace)` | Returns an immutable property map. Missing metadata throws `NoSuchNamespaceException`. No response within 30 seconds throws `RESTException`. |
| `findNamespaceMetadata(namespace)` | Returns the immutable property map, or `Optional.empty()` for missing metadata. An invalid namespace or a failed read, including no response within 30 seconds, throws the checked `NamespaceMetadataReadException`. Its cause is the Iceberg exception listed under "Permissions and failures." Each reader chooses its own fallback. |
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
| Namespace cannot be represented as one path segment; HTTP 400 on create or property update; HTTP 422 on property update | `ValidationException` |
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

Namespace metadata operations share the Tables Service client and its connection-reset retry
behavior. `loadNamespaceMetadata` and `findNamespaceMetadata` fail if no response arrives
within 30 seconds; other namespace operations have no response limit.
Interruption cancels the pending request and restores the thread's interrupted status.

A failed mutation may have committed even when the response was lost. Load the current metadata
and compare it with the intended change before submitting another write.

`listNamespaces()` lists namespaces derived from tables, so an empty namespace with metadata
may be absent from the list. `namespaceExists()` remains unsupported.

## Enable optimizer stats collection for a database

Set `maintenance.optimizer.stats.enabled=true` on the database to opt its tables into
scheduled collection. The optimizer treats `"true"` in any letter case as enabled; all other
values are off. If `analyzer.stats.enabled=false`, collection stays off regardless of either
value, and the optimizer reads no database values.

| Table value | Database value | Effective value | Stats collection |
|---|---|---|---|
| `"false"` | `"true"` | `"false"` | Off for this table |
| `"true"` | `"false"` or unset | `"true"` | On for this table |
| Unset | `"true"` | `"true"` | On by inheritance |
| Unset | `"false"` | `"false"` | Off by inheritance |
| Unset | Unset | `Optional.empty()` | Off |

A changed table or database value applies to the next analysis of each table that has a stats
row in the optimizer database. It does not change jobs already queued. Each scan reads the
database values once per database and shares them across its tables. Commit-driven analysis
reads the database values for the committed table's database. Neither path reads when every
table in scope sets the key itself. Neither path writes inherited values back to the table.

Configure `optimizer.catalog.uri` in both the optimizer service and the standalone analyzer.
It is the catalog's Tables Service URL for both table and namespace requests. Set
`optimizer.catalog.auth-token` when the Tables Service authenticates requests; the catalog
sends it as a bearer token. An HTTPS URL requires `optimizer.catalog.trust-store` or the
`TRUSTSTORE_LOCATION` environment variable; without either, the service fails to start. The
catalog identity needs
`GET_TABLE_METADATA` to read database values.

When the optimizer can't use database values, only table values apply:

| Condition | Reads database values | Logs | Tables that inherit the key |
|---|---|---|---|
| Read fails: no response within 30 seconds, a missing token or privilege, or a trust store that rejects the server certificate | Yes | Yes | Off until a later read succeeds |
| `optimizer.catalog.uri` unset | No | No | Off |
| Tables Service without the namespace route returns 404 | Yes | No; the database counts as unset | Off until the route is deployed |

Scans read databases one at a time. When a scan reads database values and the Tables Service
stops responding, each read adds up to 30 seconds per database, which also delays the other
analyzers in that scan.

## Version and deployment

Deploy the HouseTables and Tables Service namespace APIs before deploying the Iceberg 1.5 client.
