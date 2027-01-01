---
title: "StarRocks Catalog"
slug: "/jdbc-starrocks-catalog"
keywords:
- jdbc
- starrocks
- metadata
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

Apache Gravitino provides the ability to manage [StarRocks](https://www.starrocks.io/) metadata through JDBC connection.

:::caution
Gravitino saves some system information in table comments, like
`(From Gravitino, DO NOT EDIT: gravitino.v1.uid1078334182909406185)`, do not change or remove this message.
:::

## Catalog

### Catalog Capabilities

- Gravitino catalog corresponds to the StarRocks instance.
- Supports metadata management of StarRocks (3.3.x).
- Supports [column default value](./tables-and-views.md#table-column-default-value).

### Catalog Properties

See [JDBC catalog connection validation](./jdbc-catalog-connection-validation.md) for the default
validation behavior and SQL validation configuration for drivers without `Connection.isValid()` support.

Pass to a StarRocks data source any property that isn't defined by Gravitino by adding
`gravitino.bypass.` prefix as a catalog property. For example, catalog property
`gravitino.bypass.maxWaitMillis` will pass `maxWaitMillis` to the data source property.

Check the relevant data source configuration in
[data source properties](https://commons.apache.org/proper/commons-dbcp/configuration.html) for
more details.

Besides the [common catalog properties](./gravitino-server-config.md#catalog-properties-configuration), the StarRocks catalog has the following properties:

| Configuration item      | Description                                                                                                                                                                              | Default value | Required |
|-------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|
| `jdbc-url`              | JDBC URL for connecting to the database. For example, `jdbc:mysql://localhost:9030`                                                                                                      | (none)        | Yes      |
| `jdbc-driver`           | The driver of the JDBC connection. For example, `com.mysql.jdbc.Driver`.                                                                                                                 | (none)        | Yes      |
| `jdbc-user`             | The JDBC user name.                                                                                                                                                                      | (none)        | Yes      |
| `jdbc-password`         | The JDBC password.                                                                                                                                                                       | (none)        | Yes      |
| `jdbc.pool.min-size`    | The minimum number of connections in the pool. `2` by default.                                                                                                                           | `2`           | No       |
| `jdbc.pool.max-size`    | The maximum number of connections in the pool. `10` by default.                                                                                                                          | `10`          | No       |
| `jdbc.pool.max-idle`    | Maximum idle connections retained per catalog per server; capped by `jdbc.pool.max-size`; takes precedence over `gravitino.bypass.maxIdle`. Idle connections are not evicted by default. | `8`           | No       |
| `jdbc.pool.max-wait-ms` | The maximum Duration that the pool will wait for a connection to be returned; takes precedence over `gravitino.bypass.maxWaitMillis`.                                                    | `30000`       | No       |
| `jdbc-statement-timeout-seconds` | The query timeout applied to table DDL (create, alter, rename, drop and purge table), in seconds. `0` means no timeout. A positive value bounds a statement that waits on a source-side lock so it fails instead of waiting as long as the source does. Table DDL only: schema-level operations are not covered. | `0` | No |

Before using the StarRocks Catalog, you must download the corresponding JDBC driver to the `catalogs/jdbc-starrocks/libs` directory.
Gravitino doesn't package the JDBC driver for StarRocks due to licensing issues.

### Driver Version Compatibility

Use MySQL Connector/J 8.0.16 or later. StarRocks 3.3 accepts `DATETIME` without a precision
parameter. Gravitino maps `Timestamp` and `Timestamp(0)` to `DATETIME` and loads both as
`Timestamp`. The catalog rejects nonzero timestamp precision and timestamps with a time zone
to avoid silently dropping these attributes.

### Catalog Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#catalog-operations) for more details.

:::note
Sensitive catalog properties such as `jdbc-password` are hidden from the default load catalog response (`jdbc-user` is returned in plaintext). Recover `jdbc-user` / `jdbc-password` via the [credential vending API](security/credential-vending.md) (`getCredentials` / `JdbcCredential`); `jdbc-user` also remains in `properties()` when not hidden. Other non-credential secrets (secret-manager URNs, declared `hidden` properties, undeclared sensitive-named keys) use `getSecrets` / `GET .../objects/{type}/{fullName}/secrets`.
:::

## Schema

### Schema Capabilities

- Gravitino's schema concept corresponds to the StarRocks database.
- Supports creating schema.
- Supports dropping schema.

### Schema Properties

Gravitino does not support setting schema properties because StarRocks cannot return them after creation.

StarRocks does not support schema comments. When creating a schema through the REST API,
omit `comment` or use an empty string. Gravitino treats whitespace-only comments as empty
and returns HTTP 400 for a non-blank comment.

### Schema Operations

Refer to
[Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#schema-operations) for more details.

## Table

### Table Capabilities

- Gravitino's table concept corresponds to the StarRocks table.
- Supports [column default value](./tables-and-views.md#table-column-default-value).

#### Table Column Types

| Gravitino Type | StarRocks Type |
|----------------|----------------|
| `Boolean`      | `Boolean`      |
| `Byte`         | `TinyInt`      |
| `Short`        | `SmallInt`     |
| `Integer`      | `Int`          |
| `Long`         | `BigInt`       |
| `Float`        | `Float`        |
| `Double`       | `Double`       |
| `Decimal`      | `Decimal`      |
| `Date`         | `Date`         |
| `Timestamp`    | `Datetime`     |
| `VarChar`      | `VarChar`      |
| `FixedChar`    | `Char`         |
| `String`       | `String`       |
| `Binary`       | `Binary`       |


StarRocks doesn't support Gravitino `Fixed` `Timestamp_tz` `IntervalDay` `IntervalYear` `Union` `UUID` type.
The data types other than those listed above are mapped to Gravitino's **[Unparsed Type](./tables-and-views.md#unparsed-type)** that represents an unresolvable data type.

:::note
Gravitino cannot load StarRocks `array`, `map` and `struct` type correctly, because StarRocks doesn't support these types in JDBC.
:::


### Table Column Auto-Increment

Unsupported for now.

### Table Properties

- StarRocks supports table properties, and you can set them in the table properties.
- Only supports StarRocks table properties and doesn't support user-defined properties.

### Table Indexes

Creating a table with non-empty index definitions is rejected before the table is created.

When loading a table, Gravitino reports StarRocks secondary indexes with the following type mapping. Indexes of other types (e.g. `NGRAMBF`) are not reported, and table keys are not reported as indexes.

| StarRocks Index Type | Gravitino Index Type |
|----------------------|----------------------|
| `BITMAP`             | `BITMAP`             |
| `GIN`                | `INVERTED`           |
| `VECTOR`             | `VECTOR`             |

### Table Partitioning

The StarRocks catalog supports partitioned tables. 
Users can create partitioned tables in the StarRocks catalog with specific partitioning attributes. It is also supported to pre-assign partitions when creating StarRocks tables. 
Note that although Gravitino supports several partitioning strategies, StarRocks inherently only supports these two partitioning strategies:

- `RANGE`
- `LIST`

:::caution
The `fieldName` specified in the partitioning attributes must be the name of columns defined in the table.
:::

### Table Distribution

Users can also specify the distribution strategy when creating tables in the StarRocks catalog. The StarRocks catalog supports the following distribution strategies:
- `HASH`
- `RANDOM`

For the `RANDOM` distribution strategy, Gravitino uses the `EVEN` to represent it. More information about the distribution strategy defined in Gravitino can be found [here](./table-partitioning-distribution-sort-order-indexes.md#table-distribution).


### Table Operations

Refer to [Manage Relational Metadata Using Gravitino](./manage-relational-metadata-using-gravitino.md#table-operations) for more details.

#### Drop and Purge Table

- Purging an external table raises `UnsupportedOperationException` and leaves the table intact.
- Dropping a table runs `DROP TABLE` in StarRocks. Whether StarRocks keeps the dropped table in its
  recycle bin depends on the StarRocks configuration.
- Purging a table runs `DROP TABLE ... FORCE`. It bypasses the recycle bin, so `RECOVER TABLE`
  cannot restore the table or its data. Purging a missing table returns `false`.

#### Alter Table Operations

Gravitino supports these table alteration operations:

- `RenameTable`
- `UpdateComment`
- `AddColumn`
- `DeleteColumn`
- `UpdateColumnType`
- `UpdateColumnPosition`
- `SetProperty`

Please be aware that:

 - Not all table alteration operations can be processed in batches.
 - Schema changes, such as adding/modifying/dropping columns can be processed in batches.
 - The schema alteration in StarRocks is asynchronous. You might get an outdated schema if you
   execute a schema query immediately after the alteration. Pause briefly
   after the alteration. Gravitino will surface the schema-alteration status in the
   schema information in an upcoming release to solve this.
- StarRocks has limited support for [alert table properties](https://docs.starrocks.io/docs/3.3/sql-reference/sql-statements/table_bucket_part_index/ALTER_TABLE/#modify-table-properties), And it suggests modify one property at a time.  