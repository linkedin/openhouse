# Java namespace metadata

Use the Iceberg 1.5 `OpenHouseCatalog` to manage optional database-level properties through
Iceberg's `SupportsNamespaces` API. To read namespace properties, call `loadNamespaceMetadata`.
Table properties are stored and read separately.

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
| Invalid input rejected by the client; HTTP 400 on create or property update; HTTP 422 on property update | `ValidationException` |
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

## Version and deployment

Deploy the HouseTables and Tables Service namespace APIs before deploying the Iceberg 1.5 client.
