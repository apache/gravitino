---
title: "AWS Glue catalog"
slug: /aws-glue-catalog
keywords:
  - glue
  - aws
  - metadata
license: "This software is licensed under the Apache License version 2."
---

## Introduction

Apache Gravitino uses [AWS Glue Data Catalog](https://aws.amazon.com/glue/) as a metadata catalog.

### Requirements

* The Glue catalog requires network access to the AWS Glue API.
* Gravitino uses the AWS SDK v2 to communicate with Glue.

:::note
The Glue catalog is case-insensitive for schema and table names, which AWS Glue stores in lowercase. Column names of Hive-format tables are stored in lowercase as well. Iceberg tables keep the case of their column names in the Iceberg metadata, while the copy of the columns in Glue is lowercase, so some engines may not read mixed-case Iceberg columns.
:::

:::caution
Each Glue Data Catalog (one AWS account, region and `aws-glue-catalog-id`) must be managed by only one Gravitino catalog, in the same way that two Hive catalogs must not share one Hive Metastore. Two Gravitino catalogs pointing to the same Glue Data Catalog are not supported.
:::

## Catalog

### Catalog Capabilities

The Glue catalog supports creating, updating, and deleting databases and tables in the AWS Glue Data Catalog.

- Supports all table types stored in Glue (Hive, Iceberg, Delta, Parquet, and others) by default.
- Supports Hive-format table partitioning, bucketing, and sort orders.
- Does not support views. Glue views (tables with `TableType=VIRTUAL_VIEW`) are filtered out.

### Catalog Properties

Besides the [common catalog properties](./gravitino-server-config.md#catalog-properties-configuration), the Glue catalog has the following properties:

| Property Name                          | Description                                                                                                                                                                                                                                                                                                                                                                                                           | Default Value | Required | Immutable |
|----------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|-----------|
| `aws-region`                           | AWS region for the Glue Data Catalog, as a known AWS region identifier in lower case (e.g. `us-east-1`).                                                                                                                                                                                                                                                                                                              | (none)        | Yes      | Yes       |
| `aws-glue-catalog-id`                  | The 12-digit AWS account ID that owns the Glue catalog. When omitted, defaults to the caller's AWS account ID.                                                                                                                                                                                                                                                                                                        | (none)        | No       | Yes       |
| `aws-access-key-id`                    | AWS access key ID for static credential authentication. When omitted, the default credential chain is used. Temporary keys (prefix `ASIA`) are not supported, because they need a session token.                                                                                                                                                                                                                      | (none)        | No       | No        |
| `aws-secret-access-key`                | AWS secret access key paired with `aws-access-key-id`. When omitted, the default credential chain is used.                                                                                                                                                                                                                                                                                                            | (none)        | No       | No        |
| `aws-glue-endpoint`                    | Custom Glue endpoint URL for VPC endpoints or LocalStack testing (e.g. `http://localhost:4566`). Must be an `http` or `https` URL.                                                                                                                                                                                                                                                                                    | (none)        | No       | No        |
| `aws-glue-api-call-timeout-ms`         | Upper bound in milliseconds for one Glue API call made by the catalog, including all retries. Also applied to the Glue calls of Iceberg tables, but not to S3 I/O.                                                                                                                                                                                                                                                    | `30000`       | No       | No        |
| `aws-glue-api-call-attempt-timeout-ms` | Upper bound in milliseconds for a single attempt of a Glue API call. Also used as the connection and socket timeout of the S3 client used for Iceberg tables.                                                                                                                                                                                                                                                         | `10000`       | No       | No        |
| `aws-glue-max-attempts`                | Maximum number of attempts of a Glue API call made by the catalog, including the first one. Retries apply to throttling and transient failures. Also applied to the Glue calls of Iceberg tables, but not to S3 I/O.                                                                                                                                                                                                  | `4`           | No       | No        |
| `warehouse`                            | Base storage path used as the warehouse when no explicit `location` is specified at table creation time and the Glue database declares no `LocationUri` (e.g. `s3://my-bucket/warehouse`). Table location is then derived as `warehouse/database/table`. Must be a URI with a scheme. Iceberg tables need an `s3://`, `s3a://` or `s3n://` location.                                                                  | (none)        | Yes      | No        |
| `default-table-format`                 | Default format for tables created via Gravitino's `createTable()` API. Accepted values: `iceberg`, `hive`.                                                                                                                                                                                                                                                                                                            | `hive`        | No       | No        |
| `table-format-filter`                  | Comma-separated list of table formats exposed by the catalog. Accepted values: `all`, `hive`, `iceberg`, `delta`, `parquet`. A table is `iceberg` when it has `table_type=ICEBERG`, and `hive` otherwise, including Delta tables registered by other engines, so `delta` and `parquet` match no table. Tables of other formats are absent from list, load, alter and drop, and cannot be created through the catalog. | `all`         | No       | No        |

:::note
**Authentication priority**: Static credentials (`aws-access-key-id` + `aws-secret-access-key`) take precedence over the default credential chain (environment variables, instance profile, container credentials).
:::

### Catalog Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#catalog-operations) for more details.

:::note
Sensitive catalog properties such as `aws-access-key-id` / `aws-secret-access-key` are hidden from the default load catalog response. Recover them via:

- `getCredentials` / `AwsSecretKeyCredential` (and remapped `S3SecretKeyCredential` when auto-detected) — requires catalog access plus both `USE_SECRETS` and `INCLUDE_CREDENTIAL_SECRETS`, or metalake ownership
- `getSecrets` / `GET .../objects/{type}/{fullName}/secrets` with `USE_SECRETS` and `INCLUDE_CREDENTIAL_SECRETS`

See [credential vending](security/credential-vending.md) for details.
:::

## Schema

### Schema Capabilities

The Glue catalog supports creating, updating, and deleting databases in the AWS Glue Data Catalog.

### Schema Properties

The Glue catalog defines no predefined schema properties beyond `comment`. Additional key-value properties pass through to the underlying Glue database.

### Schema Operations

See [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#schema-operations).

## Table

### Table Capabilities

- The Glue catalog supports creating, updating, and deleting tables in the AWS Glue Data Catalog.
- All entries in the Glue `Table.parameters()` pass through Gravitino intact, so downstream tools can correctly identify the table format.
- Does not support column default value.
- Does not support NOT NULL constraints on columns of Hive-format tables. Iceberg tables support them. For Hive-format tables, NOT NULL on nested fields (list elements, map values and struct fields) is refused as well.
- `char` and `varchar` columns of Hive-format tables follow the Hive length limits: `char` length is 1 to 255 and `varchar` length is 1 to 65535.
- Does not support table indexes.

### Table Partitioning

The Glue catalog supports [partitioned tables](https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-PartitionedTables). Create partitioned tables in the Glue catalog by specifying the partitioning attribute.

The supported partitioning strategies depend on the table format:

- **Hive-format tables**: Only `Identity` partitioning is supported, because the native Glue partition model is Hive-style key=value.
- **Iceberg-format tables**: All Iceberg partition transforms are supported: `identity`, `year`, `month`, `day`, `hour`, `bucket`, and `truncate`.

:::caution
The `fieldName` specified in the partitioning attribute must be the name of a column defined in the table.
For Hive-format tables, the partition columns must be the last columns of the table, in partitioning order, and must have a primitive type.
:::

### Table Sort Orders and Distributions

The Glue catalog supports [bucketed sorted tables](https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL#LanguageManualDDL-BucketedSortedTables). Create bucketed sorted tables by setting the `distribution` and `sortOrders` attributes.
Although Gravitino supports several distribution strategies, AWS Glue inherently only supports a single distribution strategy (clustered by column). Therefore, the Glue catalog only supports `Hash` distribution.

:::caution
The `fieldName` specified in the `distribution` and `sortOrders` attribute must be the name of a column defined in the table.
Only plain column references are supported, the number of buckets must be at least 1, and a sort order must use the default null ordering of its direction (`nulls_first` for ascending, `nulls_last` for descending), because Glue stores only the sort direction.
:::

### Table Column Types

The Glue catalog supports all data types defined in the [Hive Language Manual](https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Types).
The following table lists the data types mapped from the Glue catalog to Gravitino.

| Glue Data Type        | Gravitino Data Type |
|-----------------------|---------------------|
| `boolean`             | `boolean`           |
| `tinyint`             | `byte`              |
| `smallint`            | `short`             |
| `int` / `integer`     | `integer`           |
| `bigint`              | `long`              |
| `float`               | `float`             |
| `double`              | `double`            |
| `double precision`    | `double`            |
| `decimal`             | `decimal`           |
| `decimal` (no args)   | `decimal(10,0)`     |
| `string`              | `string`            |
| `char`                | `char`              |
| `varchar`             | `varchar`           |
| `timestamp`           | `timestamp`         |
| `date`                | `date`              |
| `interval_year_month` | `interval_year`     |
| `interval_day_time`   | `interval_day`      |
| `binary`              | `binary`            |
| `array`               | `list`              |
| `map`                 | `map`               |
| `struct`              | `struct`            |
| `uniontype`           | `union`             |

:::info
Data types not listed above map to Gravitino **[External Type](./tables-and-views.md#external-type)**, which represents an unresolvable data type from the Glue catalog.
:::

:::caution
Unsigned integer types are not supported, because Glue and Hive have signed integers only. Struct field names must not contain `:`, `,`, `<` or `>`, because Glue type strings cannot quote them.
:::

### Table Properties

The following table lists predefined properties for Glue tables. Additional key-value properties pass through to the underlying Glue database.

:::note
**Reserved**: Fields that cannot be passed to the Gravitino server.

**Immutable**: Fields that cannot be modified once set.
:::

| Property Name       | Description                                                                                                                                                                                                                                                                           | Default Value                                                | Required | Reserved | Immutable |
|---------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------|----------|----------|-----------|
| `location` | The location for table storage, such as `s3://bucket/prefix/test_table`. When not specified at creation, it is derived from the `LocationUri` of the Glue database as `database-location/table`, falling back to `warehouse/database/table` when the database declares no location. For an Iceberg table, Gravitino reads the table root from Iceberg metadata. | (derived from database location or warehouse) | No | No | No |
| `format`            | The table file format (`parquet`, `orc`, `textfile`, etc.). When set, `input-format`, `output-format`, and `serde-lib` are derived automatically, and any of them that is also set must match. Without `format`, set all three classes or none; with none, the table is a text table. | (none)                                                       | No       | No       | Yes       |
| `input-format`      | The input format class for the table, such as `org.apache.hadoop.hive.ql.io.orc.OrcInputFormat`.                                                                                                                                                                                      | `org.apache.hadoop.mapred.TextInputFormat`                   | No       | No       | Yes       |
| `output-format`     | The output format class for the table, such as `org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat`.                                                                                                                                                                                    | `org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat` | No       | No       | Yes       |
| `serde-lib`         | The serde library class for the table, such as `org.apache.hadoop.hive.ql.io.orc.OrcSerde`.                                                                                                                                                                                           | `org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe`         | No       | No       | Yes       |
| `serde-name`        | The name of the serde.                                                                                                                                                                                                                                                                | (none)                                                       | No       | No       | No        |
| `serde.parameter.`  | The prefix of the serde parameter, such as `"serde.parameter.orc.create.index" = "true"`, indicating ORC serde lib to create row indexes.                                                                                                                                             | (none)                                                       | No       | No       | No        |
| `table-format`      | Format the table is created in: `HIVE` or `ICEBERG`. It is not stored; a loaded table reports `ICEBERG` when it has `table_type=ICEBERG`, and `HIVE` otherwise.                                                                                                                       | (catalog `default-table-format`)                             | No       | No       | Yes       |
| `metadata_location` | Iceberg table metadata file location stored in Glue `Table.parameters()`. When set during `createTable()`, registers an existing Iceberg table rather than creating a new one; see [Register an Existing Iceberg Table](#register-an-existing-iceberg-table).                         | (none)                                                       | No       | No       | No        |
| `comment`           | Used to store a table comment.                                                                                                                                                                                                                                                        | (none)                                                       | No       | Yes      | No        |

:::note
All entries in the Glue `Table.parameters()` pass through Gravitino's API layer intact. This passthrough ensures `table_type=ICEBERG`, `metadata_location=s3://...`, `spark.sql.sources.provider=delta`, and any other format indicators survive Gravitino's metadata proxy layer.
:::

### Table Operations

Refer to [Manage Relational Metadata Using Gravitino](./manage-relational-metadata-using-gravitino.md#table-operations) for more details.

#### Alter Operations

Gravitino defines a unified set of [metadata operation interfaces](./manage-relational-metadata-using-gravitino.md#alter-a-table). The following table maps Glue alter operations to Gravitino table update requests.

##### Alter table

| Glue Alter Operation     | Gravitino Table Update Request |
|--------------------------|--------------------------------|
| `Alter Table Properties` | `Set a table property`         |
| `Alter Table Comment`    | `Update comment`               |
| `Remove Properties`      | `Remove a table property`      |

:::caution
Hive-format table rename is not supported. AWS Glue does not provide a native rename API for tables; renaming would require recreating the table.
Iceberg-format table rename is supported.
:::

Use `Update comment` to change the comment of a Hive-format or Iceberg-format table. For a managed Iceberg table, the Iceberg SDK stores the `comment` property in both the metadata file and the Glue description. An update with an omitted or null `newComment` removes the property, as does removing the `comment` property directly. Gravitino then clears the remaining Glue description if it still matches the one observed before the alter and the table's metadata still has no `comment` property. The clearing write uses the Glue version from the latest read. If the write or its checks fail after the Iceberg commit, the error says the alter was committed and asks you to retry only the comment removal, unless the table no longer exists. If reloading the result fails, the error says the alter was committed; reload the table to see the committed changes.

An Iceberg table registered from an existing metadata file keeps its comment in the Glue description. Use `Update comment` to change or clear it. If the shared metadata has no `comment` property, setting that property on the registered table only stores a Glue parameter. If the shared metadata has one, the table's properties keep showing it after the comment is changed, because they are read from the metadata file.

##### Alter column

| Glue Alter Operation     | Gravitino Table Update Request    |
|--------------------------|-----------------------------------|
| `Change Column Name`     | `Rename a column`                 |
| `Change Column Type`     | `Update the type of a column`     |
| `Change Column Position` | `Update the position of a column` |
| `Change Column Comment`  | `Update the column comment`       |

:::note
For Hive-format tables, changes to nested struct fields are not supported; change the whole column instead. Partition columns only support comment changes. Making a column nullable is accepted and changes nothing, since every column is nullable already; making a column NOT NULL is refused. Bucket and sort columns can be renamed but not deleted.
:::

##### Alter partition

The Glue catalog supports partition operations via `SupportsPartitions` for Hive-format identity-partitioned tables:

- `listPartitions()` / `listPartitionNames()`
- `getPartition(partitionName)`
- `addPartition(partition)`
- `dropPartition(partitionName)`

:::caution
Only `IdentityPartition` is supported because the Glue partition model is Hive-style key=value.
:::

Partition names escape special characters in values as Hive does, for example `/` becomes `%2F`. A new partition takes its columns, formats and SerDe from the table, and its location is the table location followed by the partition name.

## Iceberg Tables

The Glue catalog supports creating and managing Iceberg-format tables through the Apache Iceberg SDK's `GlueCatalog`. When an Iceberg table is created, Gravitino writes the `metadata.json` file to S3 and registers the table in Glue with the correct `metadata_location` parameter, making it usable by Trino (Lakehouse connector), Spark, and other Iceberg-native query engines.

### Create an Iceberg Table

Set `table-format=ICEBERG` in the table properties, or configure `default-table-format=iceberg` on the catalog to make all tables Iceberg by default.

The `warehouse` catalog property is required, but it is used only as a fallback when no explicit `location` is specified and the Glue database declares no `LocationUri`. Without an explicit `location`, the table location is derived as `database-location/table` when the database declares a `LocationUri`, or as `warehouse/database/table` otherwise.

### Register an Existing Iceberg Table

To register an Iceberg table that already exists in S3, set `metadata_location` to the path of the existing `metadata.json` file during `createTable()`. Gravitino reads the metadata file before it creates the Glue table, and refuses the request if the file does not exist or is not Iceberg table metadata. No new metadata file is written.

The columns, location, partitioning and sort order of a registered table come from the metadata file. Send `"columns": []` to take the columns from the metadata file; if columns are given, their names must match it. Do not set `location`, partitioning or sort order. A property in the request cannot give a property of the metadata file another value.

A registered table shares its metadata and data files with the table it was registered from, so Gravitino marks it with the Glue parameter `gravitino.iceberg.registered=true` and afterwards changes only what Glue holds for it: property changes are stored in Glue, its comment is kept in Glue and can be changed, and column, partition and other schema changes are refused. Properties of the metadata file cannot be set or removed, because Iceberg engines read them from that file. A registered table cannot be purged.

A table registered by an earlier Gravitino version, or by a registration that stopped before the parameter was written, has no marker. Gravitino treats it as the owner of its metadata, so an alter through Gravitino writes new metadata files and forks the history it shares with the source table. Gravitino cannot detect such tables, and the parameter cannot be set through Gravitino; to protect one, add the parameter to the table directly in AWS Glue.

### Iceberg Column Types

Iceberg tables use the Iceberg type system, which differs from Hive types. The following table lists the Gravitino types supported for Iceberg tables and how they map to Iceberg types:

| Gravitino Data Type         | Iceberg Data Type           | Notes                                       |
|-----------------------------|-----------------------------|---------------------------------------------|
| `boolean`                   | `boolean`                   |                                             |
| `integer`                   | `int`                       |                                             |
| `long`                      | `long`                      |                                             |
| `float`                     | `float`                     |                                             |
| `double`                    | `double`                    |                                             |
| `decimal(p, s)`             | `decimal(p, s)`             |                                             |
| `string`                    | `string`                    |                                             |
| `varchar`                   | `string`                    | Iceberg has no variable-length char types   |
| `char`                      | `string`                    | Iceberg has no variable-length char types   |
| `date`                      | `date`                      |                                             |
| `time(6)`                   | `time`                      | Only microsecond precision (6) is supported |
| `timestamp(6)`              | `timestamp`                 |                                             |
| `timestamptz(6)`            | `timestamptz`               |                                             |
| `timestamp(9)`              | `timestamp_ns`              | Needs format version 3                      |
| `timestamptz(9)`            | `timestamptz_ns`            | Needs format version 3                      |
| `binary`                    | `binary`                    |                                             |
| `fixed(n)`                  | `fixed(n)`                  |                                             |
| `uuid`                      | `uuid`                      |                                             |
| `variant`                   | `variant`                   | Needs format version 3                      |
| `geometry(crs)`             | `geometry(crs)`             | Needs format version 3                      |
| `geography(crs, algorithm)` | `geography(crs, algorithm)` | Needs format version 3                      |
| `null`                      | `unknown`                   | Needs format version 3                      |
| `list`                      | `list`                      |                                             |
| `map`                       | `map`                       |                                             |
| `struct`                    | `struct`                    |                                             |

:::caution
`byte`, `short` and unsigned types are not supported for Iceberg tables; use `integer` or `long`.
:::

### Iceberg Table Alter Operations

For Iceberg tables, the following alter operations are supported:

| Operation                 | Gravitino Table Update Request    |
|---------------------------|-----------------------------------|
| Add column                | `Add a column`                    |
| Delete column             | `Delete a column`                 |
| Rename column             | `Rename a column`                 |
| Update column type        | `Update the type of a column`     |
| Update column position    | `Update the position of a column` |
| Update column comment     | `Update the column comment`       |
| Update column nullability | `Update column nullability`       |
| Set table property        | `Set a table property`            |
| Remove table property     | `Remove a table property`         |

Iceberg only allows a column to change from required to optional; making an optional column required, or adding a required column, is refused as an incompatible schema change.

Schema and property changes of one request are committed in one Iceberg transaction, so they are applied together or not at all. A request that reports an error may still have been applied, for example when the commit state is unknown or the reload after the commit fails, so check the table before retrying. Property changes of a registered table are stored in Glue and do not use an Iceberg transaction.

An Iceberg table gets its table root and write settings from its metadata file. An alter cannot set the Glue storage properties `location`, `format`, `input-format`, `output-format`, `serde-lib` or `serde-name` on an Iceberg table. To clear a legacy `location` or `serde-name` property, remove it with an alter. On a registered table, properties stored in its shared Iceberg metadata are immutable. The other four Glue storage keys are immutable in the server API. The location reported on load comes from the table root in Iceberg metadata, independently of any legacy `location` property.

:::caution
Nested column operations, auto-increment and column default values are not supported for Iceberg tables via this catalog.
:::

### Drop and Purge Iceberg Tables

Dropping an Iceberg table removes only its Glue entry; the metadata and data files stay in S3. Purging an Iceberg table also deletes the data and metadata files its metadata references. Hive-format tables and registered Iceberg tables cannot be purged.

### Iceberg Table Partitions

Iceberg tables keep their partitions in Iceberg metadata, not in Glue, so partition operations are not supported for them. The partitioning of an Iceberg table is reported by the table itself; fields with the `void` transform, which Iceberg v1 tables keep for dropped partition fields, are left out.

## Security

### AWS IAM Permissions

The IAM policy attached to the credential used by the Glue catalog must cover both Glue metadata access and S3 data access:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "GlueMetadataAccess",
      "Effect": "Allow",
      "Action": [
        "glue:GetCatalog",
        "glue:GetDatabase", "glue:GetDatabases",
        "glue:CreateDatabase", "glue:UpdateDatabase", "glue:DeleteDatabase",
        "glue:GetTable", "glue:GetTables",
        "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
        "glue:GetPartition", "glue:GetPartitions",
        "glue:CreatePartition", "glue:DeletePartition"
      ],
      "Resource": [
        "arn:aws:glue:<region>:<account-id>:catalog",
        "arn:aws:glue:<region>:<account-id>:database/*",
        "arn:aws:glue:<region>:<account-id>:table/*/*"
      ]
    },
    {
      "Sid": "S3DataAccess",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::<warehouse-bucket>",
        "arn:aws:s3:::<warehouse-bucket>/*"
      ]
    }
  ]
}
```
