---
title: "Paimon Catalog"
slug: "/lakehouse-paimon-catalog"
keywords:
  - lakehouse
  - Paimon
  - metadata
license: "This software is licensed under the Apache License version 2."
---

## Introduction

Apache Gravitino provides the ability to manage Apache Paimon metadata.

### Requirements

:::info
Builds with Apache Paimon `1.2`.
:::

## Catalog

### Catalog Capabilities

- Works as a catalog proxy, supporting `FilesystemCatalog`, `JdbcCatalog` and `HiveCatalog`.
- Supports DDL operations for Paimon schemas and tables.

- Doesn't support alterSchema.

### Catalog Properties

| Property name                                      | Description                                                                                                                                                                                                 | Default value                                                                  | Required                                                                                                                                                             |
|----------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `catalog-backend`                                  | Catalog backend of Gravitino Paimon catalog. Supports `filesystem`, `jdbc`, `hive` and `rest`.                                                                                                              | (none)                                                                         | Yes                                                                                                                                                                  |
| `uri`                                              | The URI configuration of the Paimon catalog. `thrift://127.0.0.1:9083` or `jdbc:postgresql://127.0.0.1:5432/db_name` or `jdbc:mysql://127.0.0.1:3306/metastore_db`. It is optional for `FilesystemCatalog`. | (none)                                                                         | required if the value of `catalog-backend` is not `filesystem`.                                                                                                      |
| `warehouse`                                        | Warehouse directory of catalog. `file:///user/hive/warehouse-paimon/` for local fs, `hdfs://namespace/hdfs/path` for HDFS , `s3://{bucket-name}/path/` for S3 or `oss://{bucket-name}/path` for Aliyun OSS  | (none)                                                                         | Yes                                                                                                                                                                  |
| `catalog-backend-name`                             | The catalog name passed to underlying Paimon catalog backend.                                                                                                                                               | The property value of `catalog-backend`, like `jdbc` for JDBC catalog backend. | No                                                                                                                                                                   |
| `authentication.type`                              | The type of authentication for Paimon catalog backend, Gravitino only supports `Kerberos` and `simple`.                                                                                                     | `simple`                                                                       | No                                                                                                                                                                   |
| `hive.metastore.sasl.enabled`                      | Whether to enable SASL authentication protocol when connect to Kerberos Hive metastore. This is a raw Hive configuration                                                                                    | `false`                                                                        | No, This value should be true in most case(Some will use SSL protocol, but it rather rare) if the value of `gravitino.iceberg-rest.authentication.type` is Kerberos. |
| `authentication.kerberos.principal`                | The principal of the Kerberos authentication.                                                                                                                                                               | (none)                                                                         | required if the value of `authentication.type` is Kerberos.                                                                                                          |
| `authentication.kerberos.keytab-uri`               | The URI of The keytab for the Kerberos authentication.                                                                                                                                                      | (none)                                                                         | required if the value of `authentication.type` is Kerberos.                                                                                                          |
| `authentication.kerberos.check-interval-sec`       | The check interval of Kerberos credential for Paimon catalog.                                                                                                                                               | 60                                                                             | No                                                                                                                                                                   |
| `authentication.kerberos.keytab-fetch-timeout-sec` | The fetch timeout of retrieving Kerberos keytab from `authentication.kerberos.keytab-uri`.                                                                                                                  | 60                                                                             | No                                                                                                                                                                   |
| `oss-endpoint`                                     | The endpoint of the Aliyun OSS.                                                                                                                                                                             | (none)                                                                         | required if the value of `warehouse` is a OSS path                                                                                                                   |
| `oss-access-key-id`                                | The access key of the Aliyun OSS.                                                                                                                                                                           | (none)                                                                         | required if the value of `warehouse` is a OSS path                                                                                                                   |
| `oss-secret-access-key`                            | The secret key the Aliyun OSS.                                                                                                                                                                              | (none)                                                                         | required if the value of `warehouse` is a OSS path                                                                                                                   |
| `s3-endpoint`                                      | The endpoint of the AWS S3.                                                                                                                                                                                 | (none)                                                                         | required if the value of `warehouse` is a S3 path                                                                                                                    |
| `s3-access-key-id`                                 | The access key of the AWS S3.                                                                                                                                                                               | (none)                                                                         | required if the value of `warehouse` is a S3 path                                                                                                                    |
| `s3-secret-access-key`                             | The secret key of the AWS S3.                                                                                                                                                                               | (none)                                                                         | required if the value of `warehouse` is a S3 path                                                                                                                    |
| `token-provider`                                   | The token provider type for Paimon catalog backend.                                                                                                                                                         | Token provider could be `bearer` or `dlf`.                                     | required if the value of `catalog-backend` is `rest`.                                                                                                                |
| `token`                                            | The bearer token for Paimon REST catalog authentication.                                                                                                                                                    | (none)                                                                         | required if the value of `token-provider` is `bearer`.                                                                                                               |
| `dlf-access-key-id`                                | The access key ID for Aliyun DLF (Data Lake Formation).                                                                                                                                                     | (none)                                                                         | required if the value of `catalog-backend` is `rest` and accessing Aliyun DLF Paimon REST server.                                                                    |
| `dlf-access-key-secret`                            | The access key secret for Aliyun DLF.                                                                                                                                                                       | (none)                                                                         | required if the value of `catalog-backend` is `rest` and accessing Aliyun DLF Paimon REST server.                                                                    |
| `dlf-security-token`                               | The security token for Aliyun DLF.                                                                                                                                                                          | (none)                                                                         | No                                                                                                                                                                   |
| `dlf-token-path`                                   | The token path for Aliyun DLF.                                                                                                                                                                              | (none)                                                                         | No                                                                                                                                                                   |
| `dlf-token-loader`                                 | The token loader for Aliyun DLF.                                                                                                                                                                            | (none)                                                                         | No                                                                                                                                                                   |

:::note
- If you want to use the `oss` or `s3` warehouse, you need to place related jars in the `catalogs/lakehouse-paimon/libs` directory, more information can be found in the [Paimon S3](https://paimon.apache.org/docs/1.2/maintenance/filesystems/#s3).
- If you use an S3 warehouse, also download [`gravitino-aws-<version>.jar`](https://mvnrepository.com/artifact/org.apache.gravitino/gravitino-aws) and place it in the `catalogs/lakehouse-paimon/libs` directory to enable credential vending. For OSS, use [`gravitino-aliyun-<version>.jar`](https://mvnrepository.com/artifact/org.apache.gravitino/gravitino-aliyun) instead.
- If you want to use REST backend, Gravitino Paimon catalog supports Aliyun DLF (Data Lake Formation) as the REST catalog service. You need to configure the DLF-related properties eg:
```
{
  "name": "dlf_paimon",
  "type": "RELATIONAL",
  "provider": "lakehouse-paimon",
  "properties": {
    "catalog-backend": "rest",
    "uri": "<catalog server url>",
    "warehouse": "gravitino",
    "token-provider": "dlf",
    "dlf-access-key-id": "<access-key-id>",
    "dlf-access-key-secret": "<access-key-secret>"
  }
}
```
connect to Aliyun DLF, more information can be found in the [Paimon REST Catalog](https://paimon.apache.org/docs/master/concepts/rest/).
- The hive backend does not support the kerberos authentication now.
- For `catalog-backend=jdbc`, `catalog-backend-name` maps to Paimon's `catalog-key`. If an existing JDBC catalog created before this mapping already sets `catalog-backend-name` and stores metadata under Paimon's previous default key (`jdbc`), set `gravitino.bypass.catalog-key=jdbc` to keep reading the existing key. Moving the metadata to the new key is only safe if no other catalog uses the existing key. See the [Migration Guide](./migration-guide.md#paimon-jdbc-catalog-catalog-backend-name-mapping-to-catalog-key).
:::

Any properties not defined by Gravitino with `gravitino.bypass.` prefix will pass to Paimon catalog properties and HDFS configuration. For example, if specify `gravitino.bypass.table.type`, `table.type` will pass to Paimon catalog properties.

#### Identifier Case Behavior

For `catalog-backend=hive`, schema, table, and view identifiers are case-insensitive; you can use any casing.

For `catalog-backend=rest`, always use the same identifier casing that was used when the object was first registered. Loading the same object with different casing is rejected.

:::caution
After upgrading, if loading an existing mixed-case object reports a retained identifier conflict,
Gravitino does not support metadata-only unregister of an individual external object. Use this
catalog-wide recovery procedure:

1. Have an administrator [force-drop the Gravitino catalog](./manage-catalogs-and-schemas.md#drop-a-catalog).
   This deletes every Gravitino registration and its privileges, tags, and other relationships in
   the catalog. It does not drop the Paimon databases, tables, views, or physical data.
2. Recreate the Gravitino catalog and load the objects again. Keep the existing
   `gravitino.identifier` properties; deleted registrations do not block new imports.
3. Reapply any privileges, tags, or other governance relationships that the new registrations need.

A source identifier can have only one active Gravitino registration. Coordinate with other
Gravitino catalogs that share the external source before resetting a catalog.
:::

#### Hadoop S3A (optional)

Paimon's native S3 filesystem uses an `s3://` warehouse and the `paimon-s3` dependency. As an
alternative, you can use Hadoop S3A with an `s3a://` warehouse. Gravitino does not package the
optional S3A dependencies by default. To enable it, add the following JARs to
`catalogs/lakehouse-paimon/libs` and restart Gravitino:

- `hadoop-aws-<hadoop-version>.jar`, with the same version as the Hadoop libraries packaged by
  Gravitino.
- The AWS SDK v2 `bundle` jar (`software.amazon.awssdk:bundle`) required by that `hadoop-aws`
  release, for example `bundle-2.35.4.jar` for `hadoop-aws-3.4.3.jar`. The older AWS SDK v1
  `aws-java-sdk-bundle` jar is only needed with Hadoop 3.3 and earlier.

The following example configures static credentials and a custom HTTP S3 endpoint:

```json
{
  "name": "paimon_s3a",
  "type": "RELATIONAL",
  "provider": "lakehouse-paimon",
  "properties": {
    "catalog-backend": "filesystem",
    "warehouse": "s3a://bucket/warehouse",
    "gravitino.bypass.hadoop.fs.s3a.access.key": "<access-key-id>",
    "gravitino.bypass.hadoop.fs.s3a.secret.key": "<secret-access-key>",
    "gravitino.bypass.hadoop.fs.s3a.endpoint": "http://s3.example.com",
    "gravitino.bypass.hadoop.fs.s3a.path.style.access": "true",
    "gravitino.bypass.hadoop.fs.s3a.connection.ssl.enabled": "false"
  }
}
```

The endpoint-related properties are only needed for a custom endpoint. Omit
`gravitino.bypass.hadoop.fs.s3a.connection.ssl.enabled` when the endpoint uses HTTPS, and enable
path-style access only when the S3-compatible service requires it. Hadoop S3A automatically
discovers `S3AFileSystem` and uses its default credential provider chain, so `fs.s3a.impl` and
`fs.s3a.aws.credentials.provider` do not need to be configured for this example. You can pass other
Hadoop S3A properties by prefixing them with `gravitino.bypass.hadoop.`.

#### JDBC Backend

If you are using JDBC backend, you must specify the properties like `jdbc-user`, `jdbc-password` and `jdbc-driver`.

| Property name   | Description                                                                                             | Default value | Required                                              |
|-----------------|---------------------------------------------------------------------------------------------------------|---------------|-------------------------------------------------------|
| `jdbc-user`     | Jdbc user of Gravitino Paimon catalog for `jdbc` backend.                                               | (none)        | required if the value of `catalog-backend` is `jdbc`. |
| `jdbc-password` | Jdbc password of Gravitino Paimon catalog for `jdbc` backend.                                           | (none)        | required if the value of `catalog-backend` is `jdbc`. |
| `jdbc-driver`   | `com.mysql.jdbc.Driver` or `com.mysql.cj.jdbc.Driver` for MySQL, `org.postgresql.Driver` for PostgreSQL | (none)        | required if the value of `catalog-backend` is `jdbc`. |

:::caution
Download the corresponding JDBC driver and place it to the `catalogs/lakehouse-paimon/libs` directory If you are using JDBC backend.
:::

### Catalog Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#catalog-operations) for more details.

:::note
Sensitive catalog properties such as `jdbc-password` and DLF credential keys are hidden from the default load catalog response (`jdbc-user` is returned in plaintext). Recover JDBC / DLF credential fields via either path:

- `getCredentials` / `JdbcCredential` / `DlfSecretKeyCredential` (requires catalog access plus both `USE_SECRETS` and `INCLUDE_CREDENTIAL_SECRETS`, or metalake ownership)
- `getSecrets` / `GET .../objects/{type}/{fullName}/secrets` with `USE_SECRETS` (declared JDBC login properties and DLF cloud access-key pairs on that catalog also need `INCLUDE_CREDENTIAL_SECRETS`)

Other non-credential secrets (secret-manager URNs, declared `hidden` properties, undeclared sensitive-named keys that are not credential properties for the object) use `getSecrets` only.

:::

## Schema

### Schema Capabilities

- Supporting createSchema, dropSchema, loadSchema and listSchema.
- Supporting cascade drop schema.

- Doesn't support alterSchema.

### Schema Properties

- Doesn't support specify location and store any schema properties when createSchema for FilesystemCatalog.
- Doesn't return any schema properties when loadSchema for FilesystemCatalog.
- Doesn't support store schema comment for FilesystemCatalog.

### Schema Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#schema-operations) for more details.

## Table

### Table Capabilities

- Supporting createTable, purgeTable, alterTable, loadTable and listTable.
- Supporting Column default value through table properties, such as `fields.{columnName}.default-value`, not column expression.

- Doesn't support dropTable.
- Supports `HASH` table distribution; doesn't support table sort orders.

:::info
Gravitino Paimon Catalog does not support dropTable, because the dropTable in Paimon will both remove the table metadata and the table location from the file system and skip the trash, we should use purgeTable instead in Gravitino.
:::

:::info
Paimon does not support auto increment column.
:::

### Table Changes

- RenameTable
- AddColumn
- DeleteColumn
- RenameColumn
- UpdateColumnComment
- UpdateColumnNullability. By default, Paimon rejects changes from nullable to `NOT NULL`.
  To allow this change, first verify that the column contains no nulls, then set the table
  option `alter-column-null-to-not-null.disabled` to `false`.
- UpdateColumnPosition
- UpdateColumnType
- UpdateComment
- SetProperty
- RemoveProperty

### Table Partitions

- Only supports Identity partitions, such as `day`, `hour`, etc.

Refer to [Paimon DDL Create Table](https://paimon.apache.org/docs/0.8/spark/sql-ddl/#create-table) for more details.

### Table Sort Orders

- Doesn't support table sort orders.

### Table Distributions

- Supports `HASH` distribution strategy with either:
  - A positive bucket number (`bucket` > 0): for primary-key tables, single-column `bucket-key` expressions are optional because Paimon can derive the bucket key from the primary key; for append-only tables without a primary key, an explicit `bucket-key` is required because Paimon rejects a positive `bucket` count when both primary keys and bucket keys are empty.
  - `Distributions.AUTO` (`-1`) without `bucket-key` expressions.
- Specifying `bucket-key` with `Distributions.AUTO` (`-1`) is rejected because Paimon requires an explicit positive bucket number when `bucket-key` is set.

### Table Indexes

- Only supports primary key Index.

:::info
We cannot specify more than one primary key Index, and a primary key Index can contain multiple fields as a joint primary key.
:::

:::info
Paimon Table primary key constraint should not be same with partition fields, this will result in only one record in a partition.
:::

### Table Column Types

| Gravitino Type    | Apache Paimon Type           |
|-------------------|------------------------------|
| `Struct`          | `Row`                        |
| `Map`             | `Map`                        |
| `List`            | `Array`                      |
| `Boolean`         | `Boolean`                    |
| `Byte`            | `TinyInt`                    |
| `Short`           | `SmallInt`                   |
| `Integer`         | `Int`                        |
| `Long`            | `BigInt`                     |
| `Float`           | `Float`                      |
| `Double`          | `Double`                     |
| `Decimal`         | `Decimal`                    |
| `String`          | `VarChar(Integer.MAX_VALUE)` |
| `VarChar`         | `VarChar`                    |
| `FixedChar`       | `Char`                       |
| `Date`            | `Date`                       |
| `Time(p)`         | `Time(p)`                    |
| `Timestamp(p)`    | `Timestamp(p)`               |
| `Timestamp_tz(p)` | `LocalZonedTimestamp(p)`     |
| `Fixed`           | `Binary`                     |
| `Binary`          | `VarBinary`                  |

:::info
Gravitino doesn't support Paimon `MultisetType` type.
:::

### Table Properties

Pass [Paimon table properties](https://paimon.apache.org/docs/0.8/maintenance/configurations/) to Gravitino when creating a Paimon table.

:::note
**Reserved**: Fields that cannot be passed to the Gravitino server.

**Immutable**: Fields that cannot be modified once set.
:::

Bucket settings are defined via Gravitino table distribution (HASH strategy). The `bucket` and
`bucket-key` options are reserved and derived from the distribution instead of being set directly.

| Configuration item | Description               | Default Value | Required | Reserved | Immutable |
|--------------------|---------------------------|---------------|----------|----------|-----------|
| `merge-engine`     | The table merge-engine.   | (none)        | No       | No       | Yes       |
| `sequence.field`   | The table sequence.field. | (none)        | No       | No       | Yes       |
| `rowkind.field`    | The table rowkind.field.  | (none)        | No       | No       | Yes       |
| `comment`          | The table comment.        | (none)        | No       | Yes      | No        |
| `owner`            | The table owner.          | (none)        | No       | Yes      | No        |
| `bucket-key`       | The table bucket-key.     | (none)        | No       | Yes      | No        |
| `bucket`           | The table bucket number.  | (none)        | No       | Yes      | No        |
| `primary-key`      | The table primary-key.    | (none)        | No       | Yes      | No        |
| `partition`        | The table partition.      | (none)        | No       | Yes      | No        |

### Table Operations

Refer to [Manage Relational Metadata Using Gravitino](./manage-relational-metadata-using-gravitino.md#table-operations) for more details.

## View

### View Capabilities

- Supports list, create, load, alter, and drop for views stored in the Paimon catalog.
- Each view must include exactly one SQL representation with dialect `query`, which serves as the canonical view definition. At most one representation per dialect is allowed.
- Additional dialect-specific SQL representations (for example, `flink`, `spark`) can be provided alongside the required `query` representation.
- The `defaultCatalog` and `defaultSchema` fields are stored as Paimon view options and can be used to resolve unqualified identifiers in the SQL text.
- View support depends on the Paimon backend. The filesystem (`catalog-backend=filesystem`) and JDBC (`catalog-backend=jdbc`) backends do not support creating views.

:::note
Rename cannot be combined with other changes in a single `alterView` call. Submit rename as a standalone request.
:::

### View Operations

Refer to [Manage view metadata using Gravitino](./manage-view-metadata-using-gravitino.md) for more details.

## Iceberg Compatibility

Paimon can maintain Iceberg metadata for a table by setting the `metadata.iceberg.storage` table property
(see [Paimon Iceberg metadata](https://paimon.apache.org/docs/master/iceberg/)). When it is set to
`rest-catalog`, Paimon publishes the table's Iceberg metadata through the Iceberg REST service named by
`metadata.iceberg.rest.uri`, and `metadata.iceberg.rest.warehouse` selects which Gravitino catalog stores
that metadata (see
[Client Catalog Selection](./iceberg-rest-service.md#client-catalog-selection)). An Iceberg client pointed
at the same service can then read the Paimon table.

:::info
Gravitino's Iceberg REST service serves table metadata as the producing engine published it, so the
visibility rules of that engine still apply.
:::

For **primary-key** tables, Paimon's publication rule decides what Iceberg readers can see. Iceberg readers
cannot merge LSM files, so for incremental commits Paimon publishes only the data files that have been
merged to the highest LSM level, while a plain `INSERT` writes its files below that level. Such writes are
committed to the Paimon table, and are visible to Paimon readers, but they do not appear in the Iceberg
metadata until a full compaction moves the merged result to the highest level. The first commit of a table
is an exception, because it publishes a full snapshot, so the first write is visible immediately.

Run a full compaction to establish the visibility boundary:

```sql
CALL paimon_catalog.sys.compact(`table` => 'db.tbl', compact_strategy => 'full');
```

Alternatively, let Paimon compact periodically with `compaction.optimization-interval` or
`full-compaction.delta-commits`. Deletion-vector mode (`metadata.iceberg.format-version` = `3`,
`deletion-vectors.enabled` = `true`, `deletion-vectors.bitmap64` = `true`, read by an Iceberg client with
v3 support) publishes files above level 0 as well, which shortens the delay but still excludes the newest
level-0 files.

See [Primary Key Tables](https://paimon.apache.org/docs/master/iceberg/primary-key-table/) in the Paimon
documentation for the full publication rules.

## HDFS Configuration

Place `core-site.xml` and `hdfs-site.xml` in the `catalogs/lakehouse-paimon/conf` directory to automatically load as the default HDFS configuration.

:::caution
When reading and writing to HDFS, the Gravitino server can only operate as the specified Kerberos user and doesn't support proxying to other Kerberos users now.
:::
