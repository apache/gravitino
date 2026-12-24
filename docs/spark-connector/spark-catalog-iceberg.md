---
title: "Spark Connector: Iceberg Catalog"
slug: "/spark-connector/spark-catalog-iceberg"
keyword: "spark connector iceberg catalog"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

The Apache Gravitino Spark connector offers the capability to read and write Iceberg tables, with the metadata managed by the Gravitino server.

## Preparation

1. Set `spark.sql.gravitino.enableIcebergSupport` to `true` in Spark configuration.
2. Download the Iceberg Spark runtime JAR and the Gravitino Spark connector runtime JAR that match your Spark minor version and Scala version, and place them in the Spark classpath.

Spark clients use a different Iceberg version than the Gravitino server (1.12.0). Use the table below to choose the correct JARs for your Spark version.

| Spark version | Scala          | Iceberg version | Iceberg client runtime artifact                         | Gravitino connector runtime artifact                                              |
|---------------|----------------|-----------------|---------------------------------------------------------|-----------------------------------------------------------------------------------|
| 3.5           | 2.12 or 2.13   | 1.12.0          | `iceberg-spark-runtime-3.5_${scala-version}-1.12.0.jar` | `gravitino-spark-connector-runtime-3.5_${scala-version}-${gravitino-version}.jar` |
| 4.0           | 2.13           | 1.12.0          | `iceberg-spark-runtime-4.0_2.13-1.12.0.jar`             | `gravitino-spark-connector-runtime-4.0_2.13-${gravitino-version}.jar`             |
| 4.1           | 2.13           | 1.12.0          | `iceberg-spark-runtime-4.1_2.13-1.12.0.jar`             | `gravitino-spark-connector-runtime-4.1_2.13-${gravitino-version}.jar`             |

Replace `${scala-version}` with `2.12` or `2.13`, and `${gravitino-version}` with your Gravitino release version.

:::caution
Use only the JARs from the matching table row. Mixing Iceberg JARs from different versions on the client classpath is not compatible and may cause runtime errors.
:::

## Capabilities

### DML and DDL Operations

- `CREATE TABLE`
- `DROP TABLE`
- `ALTER TABLE`
- `INSERT INTO&OVERWRITE`
- `SELECT`
- `MERGE INTO`
- `DELETE FROM`
- `UPDATE`
- `CALL`
- `TIME TRAVEL QUERY`
- `DESCRIBE TABLE`

### Partitioning, write order, branches and tags

In `CREATE TABLE`, Spark's `CLUSTERED BY (id) INTO 4 BUCKETS` creates an Iceberg
bucket partition on `id`. The table starts without a sort order. The connector
rejects a `SORTED BY` clause on the bucket definition. To set the table's write
order after creation, use `ALTER TABLE ... WRITE ORDERED BY`.

The following Iceberg extensions operate on an existing table. The branch and tag
examples reference the current snapshot, so run them after writing data to the table.

```sql
ALTER TABLE prod.db.sample ADD PARTITION FIELD department;
ALTER TABLE prod.db.sample WRITE ORDERED BY id DESC;
ALTER TABLE prod.db.sample CREATE BRANCH audit;
ALTER TABLE prod.db.sample CREATE TAG baseline;
```

### Unsupported Operations

- View operations.
- Metadata tables, like:
  - `{iceberg_catalog}.{iceberg_database}.{iceberg_table}.snapshots`
- AtomicCreateTableAsSelect&AtomicReplaceTableAsSelect

## SQL Example

```sql
-- Suppose iceberg_a is the Iceberg catalog name managed by Gravitino
USE iceberg_a;

CREATE DATABASE IF NOT EXISTS mydatabase;
USE mydatabase;

CREATE TABLE IF NOT EXISTS employee (
  id bigint,
  name string,
  department string,
  hire_date timestamp
) USING iceberg
PARTITIONED BY (days(hire_date));
DESC TABLE EXTENDED employee;

INSERT INTO employee
VALUES
(1, 'Alice', 'Engineering', TIMESTAMP '2021-01-01 09:00:00'),
(2, 'Bob', 'Marketing', TIMESTAMP '2021-02-01 10:30:00'),
(3, 'Charlie', 'Sales', TIMESTAMP '2021-03-01 08:45:00');

SELECT * FROM employee WHERE date(hire_date) = '2021-01-01';

UPDATE employee SET department = 'Jenny' WHERE id = 1;

DELETE FROM employee WHERE id < 2;

MERGE INTO employee
USING (SELECT 4 as id, 'David' as name, 'Engineering' as department, TIMESTAMP '2021-04-01 09:00:00' as hire_date) as new_employee
ON employee.id = new_employee.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO employee
USING (SELECT 4 as id, 'David' as name, 'Engineering' as department, TIMESTAMP '2021-04-01 09:00:00' as hire_date) as new_employee
ON employee.id = new_employee.id
WHEN MATCHED THEN DELETE
WHEN NOT MATCHED THEN INSERT *;

-- Suppose that the first snapshotId of employee is 1L and the second snapshotId is 2L
-- Rollback the snapshot for iceberg_a.mydatabase.employee to 1L
CALL iceberg_a.system.rollback_to_snapshot('iceberg_a.mydatabase.employee', 1);
-- Set the snapshot for iceberg_a.mydatabase.employee to 2L
CALL iceberg_a.system.set_current_snapshot('iceberg_a.mydatabase.employee', 2);

-- Suppose that the commit timestamp of the first snapshot is older than '2024-05-27 01:01:00'
-- Time travel to '2024-05-27 01:01:00'
SELECT * FROM employee TIMESTAMP AS OF '2024-05-27 01:01:00';
SELECT * FROM employee FOR SYSTEM_TIME AS OF '2024-05-27 01:01:00';

-- Show the details of employee, such as schema and reserved properties(like location, current-snapshot-id, provider, format, format-version, etc)
DESC EXTENDED employee;
```

For more details about `CALL`, refer to the [Spark Procedures description](https://iceberg.apache.org/docs/1.5.2/spark-procedures/#spark-procedures) in Iceberg official document.

## Catalog Properties

Gravitino spark connector will transform below property names which are defined in catalog properties to Spark Iceberg connector configuration.

| Gravitino catalog property name | Spark Iceberg connector configuration | Description                                                                                                                                                                                                         |
|---------------------------------|---------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `catalog-backend`               | `type`                                | Catalog backend type.Supports `hive` or `jdbc` or `rest` or `custom`                                                                                                                                                |
| `catalog-backend-impl`          | `catalog-impl`                        | The fully-qualified class name of a custom catalog implementation, only worked if `catalog-backend` is `custom`                                                                                                     |
| `uri`                           | `uri`                                 | Catalog backend uri                                                                                                                                                                                                 |
| `warehouse`                     | `warehouse`                           | Catalog backend warehouse                                                                                                                                                                                           |
| `jdbc-user`                     | `jdbc.user`                           | JDBC user name                                                                                                                                                                                                      |
| `jdbc-password`                 | `jdbc.password`                       | JDBC password                                                                                                                                                                                                       |
| `io-impl`                       | `io-impl`                             | The io implementation for `FileIO` in Iceberg.                                                                                                                                                                      |
| `s3-endpoint`                   | `s3.endpoint`                         | An alternative endpoint of the S3 service, This could be used for S3FileIO with any s3-compatible object storage service that has a different endpoint, or access a private S3 endpoint in a virtual private cloud. |
| `s3-region`                     | `client.region`                       | The region of the S3 service, like `us-west-2`.                                                                                                                                                                     |
| `s3-access-key-id`              | `s3.access-key-id`                    | The static access key ID used to access S3 data.                                                                                                                                                                    |
| `s3-secret-access-key`          | `s3.secret-access-key`                | The static secret access key used to access S3 data.                                                                                                                                                                |
| `s3-path-style-access`          | `s3.path-style-access`                | Whether to use path style access for S3.                                                                                                                                                                            |
| `s3-proxy-endpoint`             | `http-client.proxy-endpoint`          | The proxy endpoint for S3 requests, e.g. `http://proxy-host:8080`. Also applies to other AWS clients such as Glue.                                            |
| `oss-endpoint`                  | `oss.endpoint`                        | The endpoint of Aliyun OSS service.                                                                                                                                                                                 |
| `oss-access-key-id`             | `client.access-key-id`                | The static access key ID used to access OSS data.                                                                                                                                                                   |
| `oss-secret-access-key`         | `client.access-key-secret`            | The static secret access key used to access OSS data.                                                                                                                                                               |
| `azure-storage-account-name`    | `adls.auth.shared-key.account.name`   | The static storage account name used to access ADLS data.                                                                                                                                                           |
| `azure-storage-account-key`     | `adls.auth.shared-key.account.key`    | The static storage account key used to access ADLS data..                                                                                                                                                           |

Gravitino catalog property names with the prefix `spark.bypass.` are passed to Spark Iceberg connector. For example, using `spark.bypass.clients` to pass the `clients` to the Spark Iceberg connector.

:::info
Iceberg catalog property `cache-enabled` is setting to `false` internally and not allowed to change.
:::

## Routing Through the Gravitino Iceberg REST Server

If the Gravitino server exposes an [Iceberg REST catalog](../iceberg-rest-service.md) (IRC) endpoint for the
current metalake, the Spark connector automatically routes `hive` and `jdbc` backed Iceberg catalogs through
that endpoint instead of talking to the Hive metastore or JDBC database directly. This has no effect on
catalogs whose `catalog-backend` is already `rest` or `custom`.

Routing through the IRC server is the only way to receive short-lived, per-table **vended credentials**
that Iceberg's native REST protocol refreshes automatically. The non-REST path can still inject a single
vended credential fetched once at catalog initialization (see
[Credential vending](../security/credential-vending.md)), but it is not refreshed per table access.

REST routing is enabled by default. The endpoint is discovered once per Spark application — for the life
of the Gravitino Spark plugin, not per `SparkSession` — and is not re-checked afterward.

- If no discoverable endpoint is found (for example, the `iceberg-rest` auxiliary service is disabled or
  not configured with `catalog-config-provider=dynamic-config-provider`), catalog initialization fails
  with an actionable error. Set `spark.sql.gravitino.iceberg.rest-routing-enabled=false` to retain the
  native Hive/JDBC backend instead.
- A catalog whose warehouse uses a scheme with a native Iceberg FileIO (`s3://`, `gs://`, `abfs://`, etc.)
  must have [credential vending](../security/credential-vending.md) configured (`credential-providers`)
  for the warehouse storage before it can be routed. For example, an S3 warehouse can use
  `s3-token` or `s3-secret-key`. The `jdbc-user-password` provider authenticates to the metadata
  database only. Catalog initialization fails if the configured built-in providers cannot supply
  credentials for the warehouse. Set `rest-routing-enabled=false` for that
  catalog to keep using the legacy Hive/JDBC backend instead.

To force a specific endpoint instead of relying on auto-discovery, set:

```properties
spark.sql.gravitino.iceberg.rest-uri    http://<gravitino-host>:9001/iceberg
```

When setting the endpoint explicitly, make sure its
`gravitino.iceberg-rest.gravitino-metalake` matches the Spark application's
`spark.sql.gravitino.metalake`. The dynamic configuration provider looks up catalog
names in the metalake configured on the REST server.

To retain the legacy Hive/JDBC translation and skip endpoint discovery, disable routing explicitly:

```properties
spark.sql.gravitino.iceberg.rest-routing-enabled    false
```

If Gravitino requires authentication on the IRC endpoint, pass the Iceberg REST client's own auth
properties using the `spark.sql.gravitino.iceberg.rest.` prefix. For example, for Basic authentication:

```properties
spark.sql.gravitino.iceberg.rest.rest.auth.type            basic
spark.sql.gravitino.iceberg.rest.rest.auth.basic.username  <username>
spark.sql.gravitino.iceberg.rest.rest.auth.basic.password  <password>
```

See [Connect Spark to Iceberg REST](../iceberg-rest-engine/spark.md) for the full set of supported
`rest.auth.*` properties and how to configure them when connecting directly to the IRC endpoint.

When the Gravitino client uses Basic authentication (`spark.sql.gravitino.authType=basic`), the connector reuses its user name and password for IRC. Any `rest.auth.*` or `token` property set through `spark.sql.gravitino.iceberg.rest.*` disables the reuse.

When the Gravitino client uses token authentication (`spark.sql.gravitino.authType=token`), the connector passes its bearer token to IRC as the Iceberg `token` property. The token is read when the catalog is initialized and isn't refreshed afterwards. Any `rest.auth.*` or `token` property set through `spark.sql.gravitino.iceberg.rest.*` disables the reuse.

Kerberos can't be carried to IRC because the Iceberg REST client doesn't support SPNEGO. With `spark.sql.gravitino.authType=kerberos`, a routed Iceberg catalog fails at initialization unless its authentication is configured through `spark.sql.gravitino.iceberg.rest.*`.

When the Gravitino client uses OAuth2, the connector reuses its OAuth2 client configuration for IRC by
default. This avoids duplicating configuration when both endpoints accept the same client identity. The
equivalent explicit setting is:

```properties
spark.sql.gravitino.iceberg.reuseOAuth2    true
```

Gravitino and IRC may use different OAuth2 clients even when IRC runs as a Gravitino auxiliary service.
Override any reused value with an IRC-specific Iceberg REST property; unspecified values continue to come
from the Gravitino client configuration:

```properties
# Gravitino metadata API client
spark.sql.gravitino.authType                  oauth2
spark.sql.gravitino.oauth2.serverUri           https://identity.example.com
spark.sql.gravitino.oauth2.tokenPath           /oauth/token
spark.sql.gravitino.oauth2.credential          <gravitino-client-id>:<gravitino-client-secret>
spark.sql.gravitino.oauth2.scope               gravitino

# IRC data-plane client override
spark.sql.gravitino.iceberg.rest.credential   <irc-client-id>:<irc-client-secret>
spark.sql.gravitino.iceberg.rest.scope        iceberg
```

The IRC properties take precedence field by field. This validation also applies when reusing the Gravitino
configuration by default with no IRC-specific override at all: if the reused configuration itself is
incomplete, catalog initialization fails and identifies the missing properties. Set
`spark.sql.gravitino.iceberg.reuseOAuth2=false` when supplying a complete, independent IRC authentication
configuration or when IRC does not require OAuth2.

:::caution
Spark's UI redacts environment values whose property name matches `secret|password|token`, which does not
match `credential`. Both `spark.sql.gravitino.oauth2.credential` and `spark.sql.gravitino.iceberg.rest.credential`
are shown in plain text on the Spark UI's environment page; set `spark.redaction.regex` to also match
`credential` if this is a concern.
:::

Because vended credentials are only consumed by Iceberg's native `FileIO` implementations, make sure the
warehouse storage jars listed under [Storage](#storage) below are on the Spark classpath; the connector
derives `io-impl` automatically from the warehouse location's scheme (`s3`/`s3a`/`s3n`, `gs`,
`abfs`/`abfss`/`wasb`/`wasbs`, `oss`) unless `io-impl` is already set explicitly on the catalog.

## Storage

Spark connector could convert storage properties in the Gravitino catalog to Spark Iceberg connector automatically, No extra configuration is needed for `S3`, `ADLS`, `OSS`, `GCS`.

### S3

Download the [Iceberg AWS bundle](https://mvnrepository.com/artifact/org.apache.iceberg/iceberg-aws-bundle)
that matches the Iceberg runtime version and place it on the Spark driver and executor classpaths. This is
required for `S3FileIO` even when the Spark image already includes the AWS SDK v1 used by Hadoop S3A;
`S3FileIO` uses AWS SDK v2 from `iceberg-aws-bundle`. If the bundle is absent, initialization can fail with
a `NoClassDefFoundError` that does not identify the missing bundle directly.

### OSS

Download the [Aliyun OSS SDK](https://repo1.maven.org/maven2/com/aliyun/oss/aliyun-sdk-oss/3.18.5/aliyun-sdk-oss-3.18.5.jar)
version that matches the Iceberg runtime from the table above (3.18.5 for Iceberg 1.12.0), together with
[jdom2](https://repo1.maven.org/maven2/org/jdom/jdom2/2.0.6.1/jdom2-2.0.6.1.jar), and place
`aliyun-sdk-oss-3.18.5.jar` and `jdom2-2.0.6.1.jar` on the Spark driver and executor classpaths.
Iceberg 1.12.0 expects `OSS#deleteObject(String, String)` to return `VoidResult`, which is only true
from SDK 3.12.0 onward; with 3.10.2 every OSS delete fails with `NoSuchMethodError`.

### GCS

Please make sure the credential file is accessible by Spark, like using `export GOOGLE_APPLICATION_CREDENTIALS=/xx/application_default_credentials.json`, and download [Iceberg GCP bundle](https://mvnrepository.com/artifact/org.apache.iceberg/iceberg-gcp-bundle) and place it to the classpath of Spark.

### ADLS

Please downloading the [Iceberg Azure bundle](https://mvnrepository.com/artifact/org.apache.iceberg/iceberg-azure-bundle) and place it in the classpath of Spark.

### Other Storage

Add custom configurations with the format `spark.sql.catalog.${iceberg_catalog_name}.{configuration_key}`. Additionally, place corresponding jars which implement `FileIO` in the classpath of Spark.
