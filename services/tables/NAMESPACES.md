# Managing namespace metadata

Tables Service exposes namespace metadata through four operations from the
[Apache Iceberg 1.5.2 REST catalog specification](https://github.com/apache-iceberg/blob/apache-iceberg-1.5.2/open-api/rest-catalog-open-api.yaml).
Namespace properties are stored independently of tables. This stack does not resolve effective
table properties or apply namespace defaults to table operations. Creating or changing namespace
properties does not rewrite tables, and table operations continue to work without namespace metadata.

The OpenHouse Java client uses `openhouse` for the route prefix, regardless of its local
catalog name. The service does not use the prefix to select namespace metadata.
A namespace contains exactly one name using 1 to 128
letters, digits, or underscores. Lookup is case-insensitive, while responses retain the spelling
submitted at creation. Creating `Finance` makes `FINANCE` refer to the same record.

| Method | Route | Success |
|---|---|---|
| POST | `/v1/{prefix}/namespaces` | 200 |
| GET | `/v1/{prefix}/namespaces/{namespace}` | 200 |
| DELETE | `/v1/{prefix}/namespaces/{namespace}` | 204 |
| POST | `/v1/{prefix}/namespaces/{namespace}/properties` | 200 |

## Create and edit metadata

An administrator supplies a one-element `namespace` list and an optional `properties` map.
Loading returns the stored name and properties. A duplicate create returns 409 without changing
the original spelling or values.

To edit defaults, send an `updates` map containing the keys to set and a `removals` list containing
the keys to remove. Either collection may be omitted. Updates preserve unspecified keys. The
response identifies updated keys, removed keys, and requested removal keys that were absent. A key
appearing in both collections returns 422.

Property keys may contain well-formed Unicode and at most 512 UTF-16 code units. Empty keys,
spaces, accents, case differences, and supplementary characters are preserved. Unpaired UTF-16
surrogates and overlength keys return 400.

The proposed write limits are 4,096 UTF-8 bytes per value and 100 properties per namespace.
Both limits apply to the complete document after removals and updates, not to the number of
operations in a request. At capacity, an administrator can replace a value or remove one key
and add another in the same edit. Exceeding either limit returns 400 without changing the
stored metadata. Existing records remain readable and can be edited back within the limits.
Finish rolling out Tables Service before upgrading HouseTables. Otherwise an older Tables
Service instance can return 500 to the caller when HouseTables rejects an oversized write.

## Access and recovery

Creation, property updates, removals, and drop require `SYSTEM_ADMIN`. Loading metadata requires
`GET_TABLE_METADATA`. Authorization uses case-insensitive namespace identity.

Tables Service attempts to record one audit event for each create, read, update, or drop
that reaches the namespace service. The event includes the timestamp, cluster, caller,
namespace name, operation, and whether the service returned or threw. A failed write is
not proof that storage remained unchanged. Events contain no property keys or values.
The default handler writes to the application log at INFO; a deployment can supply an
`AuditHandler<NamespaceAuditEvent>` instead. If the handler fails, the service logs the error
without changing the operation result. Requests rejected before the namespace service
are outside this operation audit.

Invalid requests return 400 or 422. Authentication failures return 401, insufficient privileges
return 403, and looking up missing namespace metadata returns 404. Tables Service also maps a
404 from a missing HouseTables route to the same result. During rollout or when requests may be
misrouted, verify that the request reaches the matching Tables Service and HouseTables namespace
routes before interpreting 404 as absent metadata or retrying a write.

Concurrent update or drop conflicts return 409 with `CommitFailedException`. Tables Service reads
the current document once, merges the sparse request, and submits one conditional replacement.
It does not retry conflicts. Other failures return 500 and may leave a write outcome uncertain.
Read current metadata before submitting another write.

## Drop and table independence

Dropping namespace metadata does not inspect, delete, or modify tables or views. The namespace
metadata must exist, otherwise drop returns 404. Tables and views can remain after the metadata is
dropped because namespace records are optional metadata, not parent records.

Administrators must deploy the HouseTables internal namespace API and apply the
[HouseTables namespace DDL](https://github.com/linkedin/openhouse/blob/mkuchenbecker/database-properties-hts/services/housetables/ddl/0002__add_namespace_metadata.sql)
before serving namespace requests. LinkedIn rollout also requires a separate `SYSTEM_ADMIN`
authorization-handler change.
