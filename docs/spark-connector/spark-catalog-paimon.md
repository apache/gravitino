---
title: "Spark Connector: Paimon Catalog"
slug: "/spark-connector/spark-catalog-paimon"
keyword: "spark connector paimon catalog"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

The Apache Gravitino Spark connector offers the capability to read and write Paimon tables, with the metadata managed by the Gravitino server.

## Preparation

1. Set `spark.sql.gravitino.enablePaimonSupport` to `true` in Spark configuration.
2. Add the matching Paimon Spark runtime JAR to the Spark classpath.

| Spark | Scala | Paimon runtime tested with the connector |
| --- | --- | --- |
| 3.5 | 2.12 | `org.apache.paimon:paimon-spark-3.5:1.2.0` |
| 4.0 | 2.13 | `org.apache.paimon:paimon-spark-4.0_2.13:2.1.1` |

Spark 4.1 and the Scala 2.13 build of Spark 3.5 do not include the Paimon catalog.
The Paimon runtime is optional for applications that do not use this catalog.

## Capabilities

### DDL and DML Operations

- `CREATE NAMESPACE`
- `DROP NAMESPACE`
- `LIST NAMESPACE`
- `LOAD NAMESPACE`
  - Returning user-specified configs is not supported; the spark-connector currently only supports FilesystemCatalog.
- `CREATE TABLE`
  - Supports primary keys and bucket options through `TBLPROPERTIES`.
  - Supports fixed buckets through `CLUSTERED BY ... INTO ... BUCKETS`.
  - Doesn't support sort orders.
- For Hive-backed format tables, use ORC, Parquet, CSV, or JSON. Spark 4.0's Paimon runtime also recognizes `text`, which the Gravitino Hive backend does not support.
- Single-table `compact` and `remove_orphan_files` procedures require `MODIFY_TABLE` on the target table.
- `DROP TABLE`
- `ALTER TABLE`
- `LIST TABLE`
- `DESRICE TABLE`
- `SELECT`
- `INSERT INTO & OVERWRITE`
- `Schema Evolution`
- `PARTITION MANAGEMENT`, such as `LIST PARTITIONS`, `ALTER TABLE ... DROP PARTITION ...`

:::info
The Paimon FilesystemCatalog uses HDFS.
:::

#### Unsupported Operations

- `ALTER NAMESPACE`
  - Paimon does not support alter namespace.
- Row Level operations, such as `MERGE INTO`, `DELETE`, `UPDATE`, `TRUNCATE`
- Metadata tables, such as `{paimon_catalog}.{paimon_database}.{paimon_table}$snapshots`
- Other Paimon extension SQLs, such as `Tag`
- Call statements other than single-table `compact` and `remove_orphan_files`
- View
- Time Travel
- JDBC backend and object storage for FilesystemCatalog

## SQL Example

```sql
-- Suppose paimon_catalog is the Paimon catalog name managed by Gravitino
USE paimon_catalog;

CREATE DATABASE IF NOT EXISTS mydatabase;
USE mydatabase;

CREATE TABLE IF NOT EXISTS employee (
  id bigint,
  name string,
  department string,
  hire_date timestamp
) PARTITIONED BY (name);

SHOW TABLES;
DESC TABLE EXTENDED employee;

INSERT INTO employee
VALUES
(1, 'Alice', 'Engineering', TIMESTAMP '2021-01-01 09:00:00'),
(2, 'Bob', 'Marketing', TIMESTAMP '2021-02-01 10:30:00'),
(3, 'Charlie', 'Sales', TIMESTAMP '2021-03-01 08:45:00');

SELECT * FROM employee WHERE name = 'Alice';

SHOW PARTITIONS employee;
ALTER TABLE employee DROP PARTITION (`name`='Alice');
```

## Creating primary-key tables

Specify Paimon primary keys and buckets in `TBLPROPERTIES`. For example, this creates a table with a composite primary key and dynamic buckets:

```sql
CREATE TABLE source_events (
  source STRING NOT NULL,
  event_id BIGINT NOT NULL,
  payload STRING,
  dt STRING
)
PARTITIONED BY (dt)
TBLPROPERTIES (
  'primary-key' = 'source,event_id',
  'bucket' = '-1',
  'merge-engine' = 'deduplicate'
);
```

Primary-key column order is preserved, and primary-key columns become non-nullable, matching Paimon's behavior. Other column definitions are preserved. Use `bucket = '-1'` for dynamic buckets without an explicit `bucket-key`. For fixed buckets, specify a positive bucket count. An optional `bucket-key` specifies comma-separated top-level bucket columns.

Column references are resolved to the schema's actual names according to `spark.sql.caseSensitive`. Ambiguous or missing names are rejected. The connector checks property parsing and conflicting bucket declarations; Paimon validates primary-key, bucket and partition combinations when the server creates the table.

Use `PARTITIONED BY` for identity partitions. Fixed buckets can also be specified with `CLUSTERED BY`:

```sql
CREATE TABLE bucketed_events (
  event_id BIGINT,
  payload STRING,
  dt STRING
) USING paimon
PARTITIONED BY (dt)
CLUSTERED BY (event_id) INTO 4 BUCKETS;
```

If `CLUSTERED BY` and `TBLPROPERTIES` both specify a bucket count or bucket keys, their values must match. Bucket columns are represented as Paimon bucket metadata, separately from identity partitions. `SORTED BY` and non-identity partition transforms are not supported.

## Catalog Properties

Gravitino spark connector will transform below property names which are defined in catalog properties to Spark Paimon connector configuration.

| Gravitino catalog property name | Spark Paimon connector configuration | Description               |
|---------------------------------|--------------------------------------|---------------------------|
| `catalog-backend`               | `metastore`                          | Catalog backend type      |
| `uri`                           | `uri`                                | Catalog backend uri       |
| `warehouse`                     | `warehouse`                          | Catalog backend warehouse |

Gravitino catalog property names with the prefix `spark.bypass.` are passed to Spark Paimon connector. For example, using `spark.bypass.client-pool-size` to pass the `client-pool-size` to the Spark Paimon connector.
