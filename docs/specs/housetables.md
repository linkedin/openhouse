<!-- Generator: Widdershins v4.0.1 -->

<h1 id="house-tables-api">House Tables API v0.0.1</h1>

> Scroll down for code samples, example requests and responses. Select a language for code samples from the tabs above or the mobile navigation menu.

API description for House Tables API

Base URLs:

* <a href="http://localhost:8001">http://localhost:8001</a>

<a href="http://swagger.io/terms">Terms of service</a>

License: <a href="http://springdoc.org">Apache 2.0</a>

<h1 id="house-tables-api-usertable">UserTable</h1>

## Get User View identified by databaseID and tableId.

<a id="opIdgetUserView"></a>

> Code samples

`GET /hts/views`

Returns a User House Table view identified by databaseID and tableId.

<h3 id="get-user-view-identified-by-databaseid-and-tableid.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="get-user-view-identified-by-databaseid-and-tableid.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User View GET: OK|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User View GET: BAD_REQUEST|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User View GET: TBL_DB_NOT_FOUND|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|User View GET: INTERNAL_SERVER_ERROR|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Update a User View

<a id="opIdputUserView"></a>

> Code samples

`PUT /hts/views`

Updates or creates a User House Table view identified by databaseID and tableId. The endpoint declares the type; a payload may agree with it or omit it, never override it.

> Body parameter

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="update-a-user-view-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[CreateUpdateEntityRequestBodyUserTable](#schemacreateupdateentityrequestbodyusertable)|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="update-a-user-view-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User View PUT: UPDATED|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|201|[Created](https://tools.ietf.org/html/rfc7231#section-6.3.2)|User View PUT: CREATED|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User View PUT: BAD_REQUEST|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|User View PUT: CONFLICT|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Delete a User View

<a id="opIddeleteView"></a>

> Code samples

`DELETE /hts/views`

Delete a User House Table view entry identified by databaseID and tableId. Views are always hard deleted; there is no soft-deleted view store.

<h3 id="delete-a-user-view-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|

<h3 id="delete-a-user-view-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User View DELETE: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User View DELETE: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User View DELETE: TBL_DB_NOT_FOUND|None|

<aside class="success">
This operation does not require authentication
</aside>

## Get User Table identified by databaseID and tableId.

<a id="opIdgetUserTable"></a>

> Code samples

`GET /hts/tables`

Returns a User House Table identified by databaseID and tableId.

<h3 id="get-user-table-identified-by-databaseid-and-tableid.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="get-user-table-identified-by-databaseid-and-tableid.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User Table GET: OK|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table GET: TBL_DB_NOT_FOUND|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Update a User Table

<a id="opIdputUserTable"></a>

> Code samples

`PUT /hts/tables`

Updates or creates a User House Table identified by databaseID and tableId. If the table does not exist, it will be created. If the table exists, it will be updated.

> Body parameter

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="update-a-user-table-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[CreateUpdateEntityRequestBodyUserTable](#schemacreateupdateentityrequestbodyusertable)|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="update-a-user-table-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User Table PUT: UPDATED|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|201|[Created](https://tools.ietf.org/html/rfc7231#section-6.3.2)|User Table PUT: CREATED|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PUT: BAD_REQUEST|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PUT: DB_NOT_FOUND|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|User Table PUT: CONFLICT|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Delete a User Table

<a id="opIddeleteTable"></a>

> Code samples

`DELETE /v1/hts/tables`

Delete a User House Table entry identified by databaseID and tableId. Soft delete will remove the User House Table entry and store it in Soft Deleted User Table. with additional metadata deletedAtMs and purgeAfterMs. Tables soft deleted will be configured with a TTL (purgeAfterMs) to be permanently deleted unless restored.

<h3 id="delete-a-user-table-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|isSoftDelete|query|boolean|true|none|

<h3 id="delete-a-user-table-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table DELETE: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table DELETE: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table DELETE: TBL_DB_NOT_FOUND|None|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|User Table DELETE: CONFLICT. The table changed during the delete.|None|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|204|X-OpenHouse-Deleted-At-Ms|integer|int64|deletedAtMs of the soft-deleted copy. Absent if HTS kept no copy.|

<aside class="success">
This operation does not require authentication
</aside>

## Restore a Soft Deleted User Table

<a id="opIdrestoreUserTable"></a>

> Code samples

`PUT /hts/tables/restore`

Restores an existing soft-deleted User House Table identified by databaseID, tableId, and deletedAtMs.  Will fail if the table's databaseId and tableId is currently in use.

<h3 id="restore-a-soft-deleted-user-table-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|deletedAtMs|query|integer(int64)|true|none|

> Example responses

> 204 Response

<h3 id="restore-a-soft-deleted-user-table-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table PUT: NO_CONTENT|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PUT: BAD_REQUEST|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PUT: TBL_DB_NOT_FOUND|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|User Table PUT: CONFLICT|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Rename a User Table

<a id="opIdrenameTable"></a>

> Code samples

`PATCH /hts/tables/rename`

Update an existing user table, identified by databaseID and tableId, to a new databaseID and tableId. Table-scoped: a view at the source key is reported as not found.

<h3 id="rename-a-user-table-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|fromDatabaseId|query|string|true|none|
|fromTableId|query|string|true|none|
|toDatabaseId|query|string|true|none|
|toTableId|query|string|true|none|
|metadataLocation|query|string|true|none|

<h3 id="rename-a-user-table-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table PATCH: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PATCH: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PATCH: TBL_DB_NOT_FOUND|None|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|User Table PATCH: CONFLICT|None|

<aside class="success">
This operation does not require authentication
</aside>

## Search User Views by filter.

<a id="opIdgetPaginatedUserViews"></a>

> Code samples

`GET /v1/hts/views/query`

Returns paginated views from house table that fulfill the predicate.

<h3 id="search-user-views-by-filter.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|parameters|query|object|true|none|
|page|query|integer(int32)|false|none|
|size|query|integer(int32)|false|none|
|sortBy|query|string|false|none|

> Example responses

> 200 Response

```json
{
  "results": [
    {
      "deletedAtMs": 1751907524,
      "purgeAfterMs": 1751907524,
      "tableId": "my_table",
      "databaseId": "my_database",
      "tableVersion": "string",
      "metadataLocation": "string",
      "storageType": "hdfs",
      "creationTime": 1651002318265,
      "entityType": "TABLE"
    }
  ],
  "pageResults": {
    "totalPages": 0,
    "totalElements": 0,
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "first": true,
    "last": true,
    "number": 0,
    "size": 0,
    "content": [
      {
        "deletedAtMs": 1751907524,
        "purgeAfterMs": 1751907524,
        "tableId": "my_table",
        "databaseId": "my_database",
        "tableVersion": "string",
        "metadataLocation": "string",
        "storageType": "hdfs",
        "creationTime": 1651002318265,
        "entityType": "TABLE"
      }
    ],
    "pageable": {
      "sort": {
        "empty": true,
        "unsorted": true,
        "sorted": true
      },
      "offset": 0,
      "pageNumber": 0,
      "pageSize": 0,
      "paged": true,
      "unpaged": true
    },
    "numberOfElements": 0,
    "empty": true
  }
}
```

<h3 id="search-user-views-by-filter.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User View GET: OK|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User View GET: BAD_REQUEST|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|User View GET: INTERNAL_SERVER_ERROR|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Search User Table by filter.

<a id="opIdgetUserTables"></a>

> Code samples

`GET /hts/tables/query`

Returns user table from house table that fulfills the predicate. For examples, one could provide {databaseId: d1} in the map to query all tables from database d1.

<h3 id="search-user-table-by-filter.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|parameters|query|object|true|none|

> Example responses

> 200 Response

```json
{
  "results": [
    {
      "deletedAtMs": 1751907524,
      "purgeAfterMs": 1751907524,
      "tableId": "my_table",
      "databaseId": "my_database",
      "tableVersion": "string",
      "metadataLocation": "string",
      "storageType": "hdfs",
      "creationTime": 1651002318265,
      "entityType": "TABLE"
    }
  ],
  "pageResults": {
    "totalPages": 0,
    "totalElements": 0,
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "first": true,
    "last": true,
    "number": 0,
    "size": 0,
    "content": [
      {
        "deletedAtMs": 1751907524,
        "purgeAfterMs": 1751907524,
        "tableId": "my_table",
        "databaseId": "my_database",
        "tableVersion": "string",
        "metadataLocation": "string",
        "storageType": "hdfs",
        "creationTime": 1651002318265,
        "entityType": "TABLE"
      }
    ],
    "pageable": {
      "sort": {
        "empty": true,
        "unsorted": true,
        "sorted": true
      },
      "offset": 0,
      "pageNumber": 0,
      "pageSize": 0,
      "paged": true,
      "unpaged": true
    },
    "numberOfElements": 0,
    "empty": true
  }
}
```

<h3 id="search-user-table-by-filter.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User Table GET: OK|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Get Soft Deleted User Tables

<a id="opIdgetSoftDeletedUserTables"></a>

> Code samples

`GET /hts/tables/querySoftDeleted`

Returns paginated soft deleted user tables given databaseId, and/or tableId, and/or purgeAfterMs. If purgeAfterMs is provided, it will return all soft deleted tables that expire before the given timestamp. Copies of hard-deleted tables (purgeAfterMs equal to deletedAtMs), which include versions a purge job has claimed, are not returned: they cannot be restored.

<h3 id="get-soft-deleted-user-tables-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|false|none|
|purgeAfterMs|query|integer(int64)|false|none|
|page|query|integer(int32)|false|none|
|size|query|integer(int32)|false|none|
|sortBy|query|string|false|none|

> Example responses

> 200 Response

<h3 id="get-soft-deleted-user-tables-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User Table GET: OK|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table GET: BAD_REQUEST|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table GET: TBL_DB_NOT_FOUND|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## List expired Soft Deleted User Tables of all databases

<a id="opIdgetExpiredSoftDeletedUserTables"></a>

> Code samples

`GET /hts/tables/querySoftDeletedExpired`

Returns expired soft deleted user tables of all databases in 'results'. The order is purgeAfterMs, databaseId, tableId, and deletedAtMs. HTS sets the cutoff of the scan on the first page: the earlier of expiredAsOfMs and the HTS clock minus a safety margin (housetables.soft-delete.expired-list-safety-margin-ms, default 1 hour). All pages of the scan use that cutoff. A purge job must claim each returned table with PATCH /hts/tables/purge/claim before it deletes its files: a restore that read the table before it expired can still take it until the claim. If more results follow, the response has the X-OpenHouse-Next-Page-Token header. To get the next page, send its value as pageToken. The token is opaque. A response without the header is the last page.

<h3 id="list-expired-soft-deleted-user-tables-of-all-databases-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|expiredAsOfMs|query|integer(int64)|true|none|
|size|query|integer(int32)|false|none|
|pageToken|query|string|false|none|

> Example responses

> 200 Response

<h3 id="list-expired-soft-deleted-user-tables-of-all-databases-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User Table GET: OK|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table GET: BAD_REQUEST. Use a size from 1 to 1000, and send a pageToken only as a previous response returned it.|[GetAllEntityResponseBodyUserTable](#schemagetallentityresponsebodyusertable)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-OpenHouse-Next-Page-Token|string||The pageToken of the next page. Absent if this is the last page.|

<aside class="success">
This operation does not require authentication
</aside>

## Get the entity identified by databaseID and tableId, whatever its type.

<a id="opIdgetEntity"></a>

> Code samples

`GET /hts/entities`

Returns the House Table row occupying the given key, of either type, reporting which type it is. Answers name occupancy for collision detection.

<h3 id="get-the-entity-identified-by-databaseid-and-tableid,-whatever-its-type.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}
```

<h3 id="get-the-entity-identified-by-databaseid-and-tableid,-whatever-its-type.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Entity GET: OK|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Entity GET: BAD_REQUEST|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Entity GET: TBL_DB_NOT_FOUND|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|Entity GET: INTERNAL_SERVER_ERROR|[EntityResponseBodyUserTable](#schemaentityresponsebodyusertable)|

<aside class="success">
This operation does not require authentication
</aside>

## Purge Soft Deleted User Tables older than purgeAfterMs

<a id="opIdpurgeSoftDeletedUserTables"></a>

> Code samples

`DELETE /hts/tables/purge`

Permanently deletes existing Soft Deleted User Tables older than purgeAfterMs that match databaseId and tableId. If purgeAfterMs is not provided, it will delete all soft deleted tables for the given table id. It keeps the copies of hard deletes (purgeAfterMs equal to deletedAtMs), because it does not clean their files. Use DELETE /hts/tables/purge/version for them.

<h3 id="purge-soft-deleted-user-tables-older-than-purgeafterms-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|purgeAfterMs|query|integer(int64)|false|none|

<h3 id="purge-soft-deleted-user-tables-older-than-purgeafterms-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table PUT: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PUT: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PUT: TBL_DB_NOT_FOUND|None|

<aside class="success">
This operation does not require authentication
</aside>

## Claim one expired Soft Deleted User Table version for a purge

<a id="opIdclaimSoftDeletedUserTableVersionForPurge"></a>

> Code samples

`PATCH /hts/tables/purge/claim`

Claims the Soft Deleted User Table version identified by databaseId, tableId, and deletedAtMs for a purge job, only if the version has expired (purgeAfterMs <= now). The claim sets purgeAfterMs to deletedAtMs, so no restore can take the version, and DELETE /hts/tables/purge keeps it. A claim of a claimed version succeeds. A purge job must claim a version before it deletes its files, and then call DELETE /hts/tables/purge/version.

<h3 id="claim-one-expired-soft-deleted-user-table-version-for-a-purge-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|deletedAtMs|query|integer(int64)|true|none|

<h3 id="claim-one-expired-soft-deleted-user-table-version-for-a-purge-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table PURGE CLAIM: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PURGE CLAIM: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PURGE CLAIM: the version does not exist|None|
|422|[Unprocessable Entity](https://tools.ietf.org/html/rfc2518#section-10.3)|User Table PURGE CLAIM: the version has not expired|None|

<aside class="success">
This operation does not require authentication
</aside>

## Purge one expired Soft Deleted User Table version

<a id="opIdpurgeSoftDeletedUserTableVersion"></a>

> Code samples

`DELETE /hts/tables/purge/version`

Permanently deletes the Soft Deleted User Table version identified by databaseId, tableId, and deletedAtMs, only if the version has expired (purgeAfterMs <= now). A version that has not expired is kept because it can still be restored. A purge job calls this after it claims the version with PATCH /hts/tables/purge/claim and deletes its files.

<h3 id="purge-one-expired-soft-deleted-user-table-version-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|deletedAtMs|query|integer(int64)|true|none|

<h3 id="purge-one-expired-soft-deleted-user-table-version-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|User Table PURGE VERSION: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|User Table PURGE VERSION: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User Table PURGE VERSION: the version does not exist|None|
|422|[Unprocessable Entity](https://tools.ietf.org/html/rfc2518#section-10.3)|User Table PURGE VERSION: the version has not expired|None|

<aside class="success">
This operation does not require authentication
</aside>

<h1 id="house-tables-api-job">Job</h1>

## Get job details for a given jobId.

<a id="opIdgetJob"></a>

> Code samples

`GET /hts/jobs`

Returns a Job entity identified by jobId

<h3 id="get-job-details-for-a-given-jobid.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|jobId|query|string|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
    "state": "QUEUED",
    "version": "539482",
    "jobName": "my_job",
    "clusterId": "my_cluster",
    "creationTimeMs": 1651002318265,
    "startTimeMs": 1651002318265,
    "finishTimeMs": 1651002318265,
    "lastUpdateTimeMs": 1651002318265,
    "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
    "heartbeatTimeMs": 1651002318265,
    "executionId": "application_1642969576960_13278206",
    "engineType": "LIVY",
    "retentionTimeSec": 1745908497
  }
}
```

<h3 id="get-job-details-for-a-given-jobid.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Job GET: OK|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Job GET: NOT_FOUND|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|

<aside class="success">
This operation does not require authentication
</aside>

## Update a Job

<a id="opIdputJob"></a>

> Code samples

`PUT /hts/jobs`

Updates or creates a Job in the House Table and returns the job resources. If the job does not exist, it will be created. If the job exists, it will be updated.

> Body parameter

```json
{
  "entity": {
    "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
    "state": "QUEUED",
    "version": "539482",
    "jobName": "my_job",
    "clusterId": "my_cluster",
    "creationTimeMs": 1651002318265,
    "startTimeMs": 1651002318265,
    "finishTimeMs": 1651002318265,
    "lastUpdateTimeMs": 1651002318265,
    "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
    "heartbeatTimeMs": 1651002318265,
    "executionId": "application_1642969576960_13278206",
    "engineType": "LIVY",
    "retentionTimeSec": 1745908497
  }
}
```

<h3 id="update-a-job-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[CreateUpdateEntityRequestBodyJob](#schemacreateupdateentityrequestbodyjob)|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
    "state": "QUEUED",
    "version": "539482",
    "jobName": "my_job",
    "clusterId": "my_cluster",
    "creationTimeMs": 1651002318265,
    "startTimeMs": 1651002318265,
    "finishTimeMs": 1651002318265,
    "lastUpdateTimeMs": 1651002318265,
    "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
    "heartbeatTimeMs": 1651002318265,
    "executionId": "application_1642969576960_13278206",
    "engineType": "LIVY",
    "retentionTimeSec": 1745908497
  }
}
```

<h3 id="update-a-job-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Job PUT: UPDATED|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|
|201|[Created](https://tools.ietf.org/html/rfc7231#section-6.3.2)|Job PUT: CREATED|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Job PUT: BAD_REQUEST|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Job PUT: DB_NOT_FOUND|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|Job PUT: CONFLICT|[EntityResponseBodyJob](#schemaentityresponsebodyjob)|

<aside class="success">
This operation does not require authentication
</aside>

## Delete a Job

<a id="opIddeleteJob"></a>

> Code samples

`DELETE /hts/jobs`

Delete a Job entity identified by jobId

<h3 id="delete-a-job-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|jobId|query|string|true|none|

<h3 id="delete-a-job-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|204|[No Content](https://tools.ietf.org/html/rfc7231#section-6.3.5)|Job DELETE: NO_CONTENT|None|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Job DELETE: BAD_REQUEST|None|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Job DELETE: NOT_FOUND|None|

<aside class="success">
This operation does not require authentication
</aside>

## Search Jobs by filter

<a id="opIdgetAllJobs"></a>

> Code samples

`GET /hts/jobs/query`

Returns jobs that fulfills the filter predicate. For examples, one could provide {status: <QUEUED>} in the map to query all jobs with that status. 

<h3 id="search-jobs-by-filter-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|parameters|query|object|true|none|

> Example responses

> 200 Response

```json
{
  "results": [
    {
      "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
      "state": "QUEUED",
      "version": "539482",
      "jobName": "my_job",
      "clusterId": "my_cluster",
      "creationTimeMs": 1651002318265,
      "startTimeMs": 1651002318265,
      "finishTimeMs": 1651002318265,
      "lastUpdateTimeMs": 1651002318265,
      "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
      "heartbeatTimeMs": 1651002318265,
      "executionId": "application_1642969576960_13278206",
      "engineType": "LIVY",
      "retentionTimeSec": 1745908497
    }
  ],
  "pageResults": {
    "totalPages": 0,
    "totalElements": 0,
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "first": true,
    "last": true,
    "number": 0,
    "size": 0,
    "content": [
      {
        "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
        "state": "QUEUED",
        "version": "539482",
        "jobName": "my_job",
        "clusterId": "my_cluster",
        "creationTimeMs": 1651002318265,
        "startTimeMs": 1651002318265,
        "finishTimeMs": 1651002318265,
        "lastUpdateTimeMs": 1651002318265,
        "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
        "heartbeatTimeMs": 1651002318265,
        "executionId": "application_1642969576960_13278206",
        "engineType": "LIVY",
        "retentionTimeSec": 1745908497
      }
    ],
    "pageable": {
      "sort": {
        "empty": true,
        "unsorted": true,
        "sorted": true
      },
      "offset": 0,
      "pageNumber": 0,
      "pageSize": 0,
      "paged": true,
      "unpaged": true
    },
    "numberOfElements": 0,
    "empty": true
  }
}
```

<h3 id="search-jobs-by-filter-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Job GET: OK|[GetAllEntityResponseBodyJob](#schemagetallentityresponsebodyjob)|

<aside class="success">
This operation does not require authentication
</aside>

<h1 id="house-tables-api-togglestatus">ToggleStatus</h1>

## Get a toggle status applied to a table.

<a id="opIdgetTableToggleStatus"></a>

> Code samples

`GET /hts/togglestatuses`

Returns a toggle status of databaseID and tableId on a featureId

<h3 id="get-a-toggle-status-applied-to-a-table.-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|databaseId|query|string|true|none|
|tableId|query|string|true|none|
|featureId|query|string|true|none|

> Example responses

> 200 Response

```json
{
  "entity": {
    "status": "Active"
  }
}
```

<h3 id="get-a-toggle-status-applied-to-a-table.-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Toggle status GET: OK|[EntityResponseBodyToggleStatus](#schemaentityresponsebodytogglestatus)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Toggle status GET: NOT FOUND|[EntityResponseBodyToggleStatus](#schemaentityresponsebodytogglestatus)|

<aside class="success">
This operation does not require authentication
</aside>

# Schemas

<h2 id="tocS_CreateUpdateEntityRequestBodyUserTable">CreateUpdateEntityRequestBodyUserTable</h2>
<!-- backwards compatibility -->
<a id="schemacreateupdateentityrequestbodyusertable"></a>
<a id="schema_CreateUpdateEntityRequestBodyUserTable"></a>
<a id="tocScreateupdateentityrequestbodyusertable"></a>
<a id="tocscreateupdateentityrequestbodyusertable"></a>

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}

```

Request containing details of the User Table to be created/updated

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|entity|[UserTable](#schemausertable)|true|none|The entity object that clients want to create/update in the target house table.|

<h2 id="tocS_UserTable">UserTable</h2>
<!-- backwards compatibility -->
<a id="schemausertable"></a>
<a id="schema_UserTable"></a>
<a id="tocSusertable"></a>
<a id="tocsusertable"></a>

```json
{
  "deletedAtMs": 1751907524,
  "purgeAfterMs": 1751907524,
  "tableId": "my_table",
  "databaseId": "my_database",
  "tableVersion": "string",
  "metadataLocation": "string",
  "storageType": "hdfs",
  "creationTime": 1651002318265,
  "entityType": "TABLE"
}

```

The entity object that clients want to create/update in the target house table.

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|deletedAtMs|integer(int64)|false|none|Timestamp in milliseconds when the table was soft-deleted. If null, then the table is active|
|purgeAfterMs|integer(int64)|false|none|Unix timestamp in milliseconds indicating when the table will be deleted permanently by another process. If the current time is past the TTL, then the table could be arbitrarily deleted at any time.|
|tableId|string|true|none|Unique Resource identifier for a table within a Database.|
|databaseId|string|true|none|Unique Resource identifier for the Database containing the Table. Together with tableID they form a composite primary key for a user table.|
|tableVersion|string|false|none|Current Version of the user table. New record should have 'INTITAL_VERISON'|
|metadataLocation|string|true|none|Full URI for the file manifesting the newest version of a user table.|
|storageType|string|false|none|Storage type to be used for the table.|
|creationTime|integer(int64)|false|none|Creation time of the table.|
|entityType|string|false|none|Type of the catalog object occupying this (databaseId, tableId) key. Null or 'TABLE' means a table; 'VIEW' means a view. Matched case-insensitively.|

<h2 id="tocS_EntityResponseBodyUserTable">EntityResponseBodyUserTable</h2>
<!-- backwards compatibility -->
<a id="schemaentityresponsebodyusertable"></a>
<a id="schema_EntityResponseBodyUserTable"></a>
<a id="tocSentityresponsebodyusertable"></a>
<a id="tocsentityresponsebodyusertable"></a>

```json
{
  "entity": {
    "deletedAtMs": 1751907524,
    "purgeAfterMs": 1751907524,
    "tableId": "my_table",
    "databaseId": "my_database",
    "tableVersion": "string",
    "metadataLocation": "string",
    "storageType": "hdfs",
    "creationTime": 1651002318265,
    "entityType": "TABLE"
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|entity|[UserTable](#schemausertable)|true|none|The entity object that clients want to create/update in the target house table.|

<h2 id="tocS_CreateUpdateEntityRequestBodyJob">CreateUpdateEntityRequestBodyJob</h2>
<!-- backwards compatibility -->
<a id="schemacreateupdateentityrequestbodyjob"></a>
<a id="schema_CreateUpdateEntityRequestBodyJob"></a>
<a id="tocScreateupdateentityrequestbodyjob"></a>
<a id="tocscreateupdateentityrequestbodyjob"></a>

```json
{
  "entity": {
    "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
    "state": "QUEUED",
    "version": "539482",
    "jobName": "my_job",
    "clusterId": "my_cluster",
    "creationTimeMs": 1651002318265,
    "startTimeMs": 1651002318265,
    "finishTimeMs": 1651002318265,
    "lastUpdateTimeMs": 1651002318265,
    "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
    "heartbeatTimeMs": 1651002318265,
    "executionId": "application_1642969576960_13278206",
    "engineType": "LIVY",
    "retentionTimeSec": 1745908497
  }
}

```

Request containing details of the User Table to be created/updated

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|entity|[Job](#schemajob)|true|none|The entity object that clients want to create/update in the target house table.|

<h2 id="tocS_Job">Job</h2>
<!-- backwards compatibility -->
<a id="schemajob"></a>
<a id="schema_Job"></a>
<a id="tocSjob"></a>
<a id="tocsjob"></a>

```json
{
  "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
  "state": "QUEUED",
  "version": "539482",
  "jobName": "my_job",
  "clusterId": "my_cluster",
  "creationTimeMs": 1651002318265,
  "startTimeMs": 1651002318265,
  "finishTimeMs": 1651002318265,
  "lastUpdateTimeMs": 1651002318265,
  "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
  "heartbeatTimeMs": 1651002318265,
  "executionId": "application_1642969576960_13278206",
  "engineType": "LIVY",
  "retentionTimeSec": 1745908497
}

```

The entity object that clients want to create/update in the target house table.

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|jobId|string|true|none|Unique Resource identifier for a job within a Database.|
|state|string|false|none|State for the job|
|version|string|false|none|Version of the job entry in HTS. HTS internally generates the next version after a successful PUT.The value would be a string representing a random integer.|
|jobName|string|true|none|Name of a job, doesn't need to be unique|
|clusterId|string|true|none|Unique identifier for the cluster|
|creationTimeMs|integer(int64)|false|none|Job creation time in unix epoch milliseconds|
|startTimeMs|integer(int64)|false|none|Job start time in unix epoch milliseconds|
|finishTimeMs|integer(int64)|false|none|Job finish time in unix epoch milliseconds|
|lastUpdateTimeMs|integer(int64)|false|none|Job contents last update time in unix epoch milliseconds|
|jobConf|string|false|none|Job config|
|heartbeatTimeMs|integer(int64)|false|none|Running job heartbeat timestamp in milliseconds|
|executionId|string|false|none|Launched job execution id specific to engine|
|engineType|string|false|none|Engine type that job submitted to|
|retentionTimeSec|integer(int64)|false|none|Job retention time in seconds. This is used to retain job based defined retention period|

<h2 id="tocS_EntityResponseBodyJob">EntityResponseBodyJob</h2>
<!-- backwards compatibility -->
<a id="schemaentityresponsebodyjob"></a>
<a id="schema_EntityResponseBodyJob"></a>
<a id="tocSentityresponsebodyjob"></a>
<a id="tocsentityresponsebodyjob"></a>

```json
{
  "entity": {
    "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
    "state": "QUEUED",
    "version": "539482",
    "jobName": "my_job",
    "clusterId": "my_cluster",
    "creationTimeMs": 1651002318265,
    "startTimeMs": 1651002318265,
    "finishTimeMs": 1651002318265,
    "lastUpdateTimeMs": 1651002318265,
    "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
    "heartbeatTimeMs": 1651002318265,
    "executionId": "application_1642969576960_13278206",
    "engineType": "LIVY",
    "retentionTimeSec": 1745908497
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|entity|[Job](#schemajob)|true|none|The entity object that clients want to create/update in the target house table.|

<h2 id="tocS_GetAllEntityResponseBodyUserTable">GetAllEntityResponseBodyUserTable</h2>
<!-- backwards compatibility -->
<a id="schemagetallentityresponsebodyusertable"></a>
<a id="schema_GetAllEntityResponseBodyUserTable"></a>
<a id="tocSgetallentityresponsebodyusertable"></a>
<a id="tocsgetallentityresponsebodyusertable"></a>

```json
{
  "results": [
    {
      "deletedAtMs": 1751907524,
      "purgeAfterMs": 1751907524,
      "tableId": "my_table",
      "databaseId": "my_database",
      "tableVersion": "string",
      "metadataLocation": "string",
      "storageType": "hdfs",
      "creationTime": 1651002318265,
      "entityType": "TABLE"
    }
  ],
  "pageResults": {
    "totalPages": 0,
    "totalElements": 0,
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "first": true,
    "last": true,
    "number": 0,
    "size": 0,
    "content": [
      {
        "deletedAtMs": 1751907524,
        "purgeAfterMs": 1751907524,
        "tableId": "my_table",
        "databaseId": "my_database",
        "tableVersion": "string",
        "metadataLocation": "string",
        "storageType": "hdfs",
        "creationTime": 1651002318265,
        "entityType": "TABLE"
      }
    ],
    "pageable": {
      "sort": {
        "empty": true,
        "unsorted": true,
        "sorted": true
      },
      "offset": 0,
      "pageNumber": 0,
      "pageSize": 0,
      "paged": true,
      "unpaged": true
    },
    "numberOfElements": 0,
    "empty": true
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|results|[[UserTable](#schemausertable)]|false|read-only|List of user table objects in House table|
|pageResults|[PageUserTable](#schemapageusertable)|false|none|Page of user table objects in House table|

<h2 id="tocS_PageUserTable">PageUserTable</h2>
<!-- backwards compatibility -->
<a id="schemapageusertable"></a>
<a id="schema_PageUserTable"></a>
<a id="tocSpageusertable"></a>
<a id="tocspageusertable"></a>

```json
{
  "totalPages": 0,
  "totalElements": 0,
  "sort": {
    "empty": true,
    "unsorted": true,
    "sorted": true
  },
  "first": true,
  "last": true,
  "number": 0,
  "size": 0,
  "content": [
    {
      "deletedAtMs": 1751907524,
      "purgeAfterMs": 1751907524,
      "tableId": "my_table",
      "databaseId": "my_database",
      "tableVersion": "string",
      "metadataLocation": "string",
      "storageType": "hdfs",
      "creationTime": 1651002318265,
      "entityType": "TABLE"
    }
  ],
  "pageable": {
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "offset": 0,
    "pageNumber": 0,
    "pageSize": 0,
    "paged": true,
    "unpaged": true
  },
  "numberOfElements": 0,
  "empty": true
}

```

Page of user table objects in House table

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|totalPages|integer(int32)|false|none|none|
|totalElements|integer(int64)|false|none|none|
|sort|[SortObject](#schemasortobject)|false|none|none|
|first|boolean|false|none|none|
|last|boolean|false|none|none|
|number|integer(int32)|false|none|none|
|size|integer(int32)|false|none|none|
|content|[[UserTable](#schemausertable)]|false|none|[The entity object that clients want to create/update in the target house table.]|
|pageable|[PageableObject](#schemapageableobject)|false|none|none|
|numberOfElements|integer(int32)|false|none|none|
|empty|boolean|false|none|none|

<h2 id="tocS_PageableObject">PageableObject</h2>
<!-- backwards compatibility -->
<a id="schemapageableobject"></a>
<a id="schema_PageableObject"></a>
<a id="tocSpageableobject"></a>
<a id="tocspageableobject"></a>

```json
{
  "sort": {
    "empty": true,
    "unsorted": true,
    "sorted": true
  },
  "offset": 0,
  "pageNumber": 0,
  "pageSize": 0,
  "paged": true,
  "unpaged": true
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|sort|[SortObject](#schemasortobject)|false|none|none|
|offset|integer(int64)|false|none|none|
|pageNumber|integer(int32)|false|none|none|
|pageSize|integer(int32)|false|none|none|
|paged|boolean|false|none|none|
|unpaged|boolean|false|none|none|

<h2 id="tocS_SortObject">SortObject</h2>
<!-- backwards compatibility -->
<a id="schemasortobject"></a>
<a id="schema_SortObject"></a>
<a id="tocSsortobject"></a>
<a id="tocssortobject"></a>

```json
{
  "empty": true,
  "unsorted": true,
  "sorted": true
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|empty|boolean|false|none|none|
|unsorted|boolean|false|none|none|
|sorted|boolean|false|none|none|

<h2 id="tocS_EntityResponseBodyToggleStatus">EntityResponseBodyToggleStatus</h2>
<!-- backwards compatibility -->
<a id="schemaentityresponsebodytogglestatus"></a>
<a id="schema_EntityResponseBodyToggleStatus"></a>
<a id="tocSentityresponsebodytogglestatus"></a>
<a id="tocsentityresponsebodytogglestatus"></a>

```json
{
  "entity": {
    "status": "Active"
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|entity|[ToggleStatus](#schematogglestatus)|true|none|Representing a row in the house table|

<h2 id="tocS_ToggleStatus">ToggleStatus</h2>
<!-- backwards compatibility -->
<a id="schematogglestatus"></a>
<a id="schema_ToggleStatus"></a>
<a id="tocStogglestatus"></a>
<a id="tocstogglestatus"></a>

```json
{
  "status": "Active"
}

```

Representing a row in the house table 

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|status|string|true|none|Status of an entity with respect to whether a feature has been toggled on|

#### Enumerated Values

|Property|Value|
|---|---|
|status|ACTIVE|
|status|INACTIVE|

<h2 id="tocS_GetAllEntityResponseBodyJob">GetAllEntityResponseBodyJob</h2>
<!-- backwards compatibility -->
<a id="schemagetallentityresponsebodyjob"></a>
<a id="schema_GetAllEntityResponseBodyJob"></a>
<a id="tocSgetallentityresponsebodyjob"></a>
<a id="tocsgetallentityresponsebodyjob"></a>

```json
{
  "results": [
    {
      "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
      "state": "QUEUED",
      "version": "539482",
      "jobName": "my_job",
      "clusterId": "my_cluster",
      "creationTimeMs": 1651002318265,
      "startTimeMs": 1651002318265,
      "finishTimeMs": 1651002318265,
      "lastUpdateTimeMs": 1651002318265,
      "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
      "heartbeatTimeMs": 1651002318265,
      "executionId": "application_1642969576960_13278206",
      "engineType": "LIVY",
      "retentionTimeSec": 1745908497
    }
  ],
  "pageResults": {
    "totalPages": 0,
    "totalElements": 0,
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "first": true,
    "last": true,
    "number": 0,
    "size": 0,
    "content": [
      {
        "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
        "state": "QUEUED",
        "version": "539482",
        "jobName": "my_job",
        "clusterId": "my_cluster",
        "creationTimeMs": 1651002318265,
        "startTimeMs": 1651002318265,
        "finishTimeMs": 1651002318265,
        "lastUpdateTimeMs": 1651002318265,
        "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
        "heartbeatTimeMs": 1651002318265,
        "executionId": "application_1642969576960_13278206",
        "engineType": "LIVY",
        "retentionTimeSec": 1745908497
      }
    ],
    "pageable": {
      "sort": {
        "empty": true,
        "unsorted": true,
        "sorted": true
      },
      "offset": 0,
      "pageNumber": 0,
      "pageSize": 0,
      "paged": true,
      "unpaged": true
    },
    "numberOfElements": 0,
    "empty": true
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|results|[[Job](#schemajob)]|false|read-only|List of user table objects in House table|
|pageResults|[PageJob](#schemapagejob)|false|none|Page of user table objects in House table|

<h2 id="tocS_PageJob">PageJob</h2>
<!-- backwards compatibility -->
<a id="schemapagejob"></a>
<a id="schema_PageJob"></a>
<a id="tocSpagejob"></a>
<a id="tocspagejob"></a>

```json
{
  "totalPages": 0,
  "totalElements": 0,
  "sort": {
    "empty": true,
    "unsorted": true,
    "sorted": true
  },
  "first": true,
  "last": true,
  "number": 0,
  "size": 0,
  "content": [
    {
      "jobId": "24efc962-9962-4522-b0b6-29490d7d8a0e",
      "state": "QUEUED",
      "version": "539482",
      "jobName": "my_job",
      "clusterId": "my_cluster",
      "creationTimeMs": 1651002318265,
      "startTimeMs": 1651002318265,
      "finishTimeMs": 1651002318265,
      "lastUpdateTimeMs": 1651002318265,
      "jobConf": "{'jobType': 'RETENTION', 'table': 'db.tb'}",
      "heartbeatTimeMs": 1651002318265,
      "executionId": "application_1642969576960_13278206",
      "engineType": "LIVY",
      "retentionTimeSec": 1745908497
    }
  ],
  "pageable": {
    "sort": {
      "empty": true,
      "unsorted": true,
      "sorted": true
    },
    "offset": 0,
    "pageNumber": 0,
    "pageSize": 0,
    "paged": true,
    "unpaged": true
  },
  "numberOfElements": 0,
  "empty": true
}

```

Page of user table objects in House table

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|totalPages|integer(int32)|false|none|none|
|totalElements|integer(int64)|false|none|none|
|sort|[SortObject](#schemasortobject)|false|none|none|
|first|boolean|false|none|none|
|last|boolean|false|none|none|
|number|integer(int32)|false|none|none|
|size|integer(int32)|false|none|none|
|content|[[Job](#schemajob)]|false|none|[The entity object that clients want to create/update in the target house table.]|
|pageable|[PageableObject](#schemapageableobject)|false|none|none|
|numberOfElements|integer(int32)|false|none|none|
|empty|boolean|false|none|none|

