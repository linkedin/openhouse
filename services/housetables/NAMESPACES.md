# Namespace metadata administration

Namespace metadata stores optional namespace properties. Ordinary table operations remain
independent of these records; this feature does not yet expose effective table properties.

Administrators manage properties through the public namespace API. Creating, updating, and
dropping metadata require SYSTEM_ADMIN; metadata reads use GET_TABLE_METADATA. The internal
House Tables API persists metadata supplied by trusted service callers. Tables Service
validates public namespace names and properties, including disjoint updates and removals,
before calling House Tables.

## Names and property changes

Names resolve case-insensitively and retain their insertion spelling. Creating `Finance`
and then requesting `FINANCE` returns the same identity and the name `Finance`. A duplicate
create with another spelling fails without replacing the existing record.

The public Tables Service API applies sparse updates: supplied keys are set and requested
keys are removed while other properties are retained. The internal House Tables API instead
replaces the complete property document and requires the namespace UUID and current revision.
Property names are case-sensitive. A namespace keeps its UUID across updates; dropping and
recreating it creates a new UUID. Version conflicts reject stale concurrent edits, including
an empty update.

The public API requires create, update, and removal keys to contain well-formed Unicode and
at most 512 UTF-16 code units. Empty keys, spaces, accents, case differences, and supplementary
characters round-trip.

House Tables also checks the [proposed property limits](../tables/NAMESPACES.md#create-and-edit-metadata)
on every create and complete replacement. An oversized document returns 400 without advancing
the stored revision.

## Deletion and recovery

Deleting namespace metadata leaves table metadata and files intact. The public API permits
dropping metadata while a table or view occupies the namespace. Table creation and metadata
deletion are independent, so a concurrent table create can succeed even when a namespace drop
succeeds. A namespace record is not a mandatory parent of a table.

A failed write does not establish whether a mutation committed. Read the metadata and
reconcile its identity and properties with the intended change before submitting another write.
In particular, a repeated create can encounter an existing record and a repeated delete can
encounter an absent record after the original request succeeded.
