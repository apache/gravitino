---
title: "MySQL Catalog"
slug: "/jdbc-mysql-catalog"
keywords:
- jdbc
- MySQL
- metadata
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

Apache Gravitino provides the ability to manage MySQL metadata.

:::caution
Gravitino saves some system information in schema and table comment, like `(From Gravitino, DO NOT EDIT: gravitino.v1.uid1078334182909406185)`, do not change or remove this message.
:::

## Catalog

### Catalog Capabilities

- Gravitino catalog corresponds to the MySQL instance.
- Supports metadata management of MySQL (5.7, 8.0).
- Supports DDL operation for MySQL databases and tables.
- Supports table index.
- Supports [column default value](./tables-and-views.md#table-column-default-value) and [auto-increment](./tables-and-views.md#table-column-auto-increment).
- Supports managing MySQL table features through table properties, like using `engine` to set MySQL storage engine.

### Catalog Properties

See [JDBC catalog connection validation](./jdbc-catalog-connection-validation.md) for the default
validation behavior and SQL validation configuration for drivers without `Connection.isValid()` support.

Pass to a MySQL data source any property that isn't defined by Gravitino by adding `gravitino.bypass.` prefix as a catalog property. For example, catalog property `gravitino.bypass.maxWaitMillis` will pass `maxWaitMillis` to the data source property.

Check the relevant data source configuration in [data source properties](https://commons.apache.org/proper/commons-dbcp/configuration.html)

When using Gravitino with Trino, pass the Trino MySQL connector configuration using the `trino.bypass.` prefix. For example, using `trino.bypass.join-pushdown.strategy` to pass the `join-pushdown.strategy` to the Gravitino MySQL catalog in Trino runtime.

If you use a JDBC catalog, you must provide `jdbc-url`, `jdbc-driver`, `jdbc-user` and `jdbc-password` to catalog properties.
Besides the [common catalog properties](./gravitino-server-config.md#catalog-properties-configuration), the MySQL catalog has the following properties:

| Configuration item      | Description                                                                                                                                                                              | Default value | Required |
|-------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|
| `jdbc-url`              | JDBC URL for connecting to the database. For example, `jdbc:mysql://localhost:3306`                                                                                                      | (none)        | Yes      |
| `jdbc-driver`           | The driver of the JDBC connection. For example, `com.mysql.jdbc.Driver` or `com.mysql.cj.jdbc.Driver`.                                                                                   | (none)        | Yes      |
| `jdbc-user`             | The JDBC user name.                                                                                                                                                                      | (none)        | Yes      |
| `jdbc-password`         | The JDBC password.                                                                                                                                                                       | (none)        | Yes      |
| `jdbc.pool.min-size`    | The minimum number of connections in the pool. `2` by default.                                                                                                                           | `2`           | No       |
| `jdbc.pool.max-size`    | The maximum number of connections in the pool. `10` by default.                                                                                                                          | `10`          | No       |
| `jdbc.pool.max-idle`    | Maximum idle connections retained per catalog per server; capped by `jdbc.pool.max-size`; takes precedence over `gravitino.bypass.maxIdle`. Idle connections are not evicted by default. | `8`           | No       |
| `jdbc.pool.max-wait-ms` | The maximum Duration that the pool will wait for a connection to be returned; takes precedence over `gravitino.bypass.maxWaitMillis`.                                                    | `30000`       | No       |

:::caution
Gravitino does not package the MySQL JDBC driver, because MySQL Connector/J is
GPLv2 and cannot be redistributed. You must supply it yourself.

Download MySQL Connector/J (`com.mysql:mysql-connector-j`, 8.0.16 or later; the
`com.mysql.cj.jdbc.Driver` class) from
[Maven Central](https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/) and
place the JAR in the `catalogs/jdbc-mysql/libs` directory.

For container or Kubernetes deployments where you cannot copy into that
directory directly, supply the driver through your deployment's mechanism for
adding catalog libraries. The catalog fails fast at creation time with a clear
message if the driver is absent.
:::

### Driver Version Compatibility

The fractional seconds precision of `TIME(p)`, `DATETIME(p)` and `TIMESTAMP(p)` columns is derived from the
JDBC metadata, whose `COLUMN_SIZE` is only accurate with MySQL Connector/J 8.0.16 or later. With an older
driver the catalog logs a warning and falls back to `information_schema.columns` for the precision.

**Example warning log:**
```
WARN: MySQL driver version mysql-connector-java-8.0.11 is below 8.0.16, columnSize may not be accurate
for precision calculation. Falling back to information_schema for the TIMESTAMP precision.
```

**Recommended driver versions:**
- `mysql-connector-java-8.0.16` or higher

### Catalog Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#catalog-operations) for more details.

:::note
Sensitive catalog properties such as `jdbc-password` are hidden from the default load catalog response (`jdbc-user` is returned in plaintext). Recover `jdbc-user` / `jdbc-password` via the [credential vending API](security/credential-vending.md) (`getCredentials` / `JdbcCredential`); `jdbc-user` also remains in `properties()` when not hidden. Other non-credential secrets (secret-manager URNs, declared `hidden` properties, undeclared sensitive-named keys) use `getSecrets` / `GET .../objects/{type}/{fullName}/secrets`.
:::

## Schema

### Schema Capabilities

- Gravitino's schema concept corresponds to the MySQL database.
- Supports creating schema, but does not support setting comment.
- Supports dropping schema.
- Supports cascade dropping schema.

### Schema Properties

- Doesn't support any schema property settings.

### Schema Operations

Refer to [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#schema-operations) for more details.

## Table

### Table Capabilities

- Gravitino's table concept corresponds to the MySQL table.
- Supports DDL operation for MySQL tables.
- Supports index.
- Supports [column default value](./tables-and-views.md#table-column-default-value) and [auto-increment](./tables-and-views.md#table-column-auto-increment)..
- Supports managing MySQL table features through table properties, like using `engine` to set MySQL storage engine.

### Table Column Types

| Gravitino Type       | MySQL Type          |
|----------------------|---------------------|
| `Byte`               | `Tinyint`           |
| `Unsigned Byte`      | `Tinyint Unsigned`  |
| `Short`              | `Smallint`          |
| `Unsigned Short`     | `Smallint Unsigned` |
| `Integer`            | `Int`               |
| `Unsigned Integer`   | `Int Unsigned`      |
| `Long`               | `Bigint`            |
| `Unsigned Long`      | `Bigint Unsigned`   |
| `Float`              | `Float`             |
| `Double`             | `Double`            |
| `String`             | `Text`              |
| `Date`               | `Date`              |
| `Time[(p)]`          | `Time[(p)]`         |
| `Timestamp_tz[(p)]`  | `Timestamp(p)`      |
| `Timestamp[(p)]`     | `Datetime[(p)]`     |
| `Decimal`            | `Decimal`           |
| `VarChar`            | `VarChar`           |
| `FixedChar`          | `FixedChar`         |
| `Binary`             | `LONGBLOB`          |
| `BOOLEAN`            | `BIT`               |

New `Binary` columns use variable-length `LONGBLOB`. Existing `LONGBLOB` columns now load as
`Binary`. Native `BINARY(n)` columns load as external types so subsequent alterations retain
their width, including `BINARY(0)`. To store more than one byte in an existing `BINARY(1)` column,
change its type explicitly.

For new definitions the catalog accepts `CHAR` lengths from 1 to 255 and `VARCHAR` lengths
from 1 to 65535. The database can impose tighter row size and character set limits.
Existing `CHAR(0)` and `VARCHAR(0)` columns load as external types so that changing a comment
preserves the original declaration.

Gravitino reads the table defaults into the `default-charset` and `default-collation` table
properties. Supply these properties when recreating a table to retain the defaults. A `String`,
`VarChar`, or `FixedChar` column carries charset and collation attributes only when its effective
settings differ from the table defaults. Columns that match the defaults retain the existing
character type and string JSON representation.

MySQL CREATE and ALTER statements use the attributes on a character type when provided. A
character-to-character type change with neither attribute specified preserves the column's current
settings. Changing only the table defaults affects newly defined columns and leaves the existing
column encodings in place. MySQL reports character lengths through JDBC in characters.

The catalog uses one per-table `information_schema.columns` lookup for character metadata and
other column details that JDBC does not report. Clients predating the attributed object representation
read character types with overrides as `UnparsedType`.

:::info
MySQL doesn't support Gravitino `Fixed` `Struct` `List` `Map` `IntervalDay` `IntervalYear` `Union` `UUID` type.
Meanwhile, the data types other than listed above are mapped to Gravitino **[External Type](./tables-and-views.md#external-type)** that represents an unresolvable data type.
:::

### Table Column Auto-Increment

:::note
MySQL setting an auto-increment column requires simultaneously setting a unique index; otherwise, an error will occur.
:::

<Tabs groupId='language' queryString>
<TabItem value="json" label="JSON">

```json
{
  "columns": [
    {
      "name": "id",
      "type": "integer",
      "comment": "id column comment",
      "nullable": false,
      "autoIncrement": true
    },
    {
      "name": "name",
      "type": "varchar(500)",
      "comment": "name column comment",
      "nullable": true,
      "autoIncrement": false
    }
  ],
  "indexes": [
    {
      "indexType": "primary_key",
      "name": "PRIMARY",
      "fieldNames": [["id"]]
    }
  ]
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
Column[] cols = new Column[] {
    Column.of("id", Types.IntegerType.get(), "id column comment", false, true, null),
    Column.of("name", Types.VarCharType.of(500), "Name of the user", true, false, null)
};
Index[] indexes = new Index[] {
    Indexes.of(IndexType.PRIMARY_KEY, "PRIMARY", new String[][]{{"id"}}, Map.of())
};
```

</TabItem>
</Tabs>

### Table Properties

Although MySQL itself does not support table properties, Gravitino offers table property management for MySQL tables through the `jdbc-mysql` catalog, enabling control over table features. The supported properties are listed as follows:

:::note
**Reserved**: Fields that cannot be passed to the Gravitino server.

**Immutable**: Fields that cannot be modified once set.
:::

:::caution
For MySQL table options, use the Gravitino property names listed below. Unknown properties, including SQL option names such as `ENGINE` or `ROW_FORMAT`, are rejected. Use the Gravitino property name `engine` instead. Metadata keys shared by every entity, such as the credential-vending settings, are accepted but not applied to MySQL tables.

These properties can only be specified when creating a table; they cannot be changed or removed afterwards. Values are validated against their declared types before DDL is executed.
:::

| Property Name           | Description                                                                                                                                                                                                        | Default Value | Required | Reserved | Immutable |
|-------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|----------|-----------|
| `engine`                | The engine used by the table. For example `MyISAM`, `MEMORY`, `CSV`, `ARCHIVE`, `BLACKHOLE`, `FEDERATED`, `ndbinfo`, `MRG_MYISAM`, `PERFORMANCE_SCHEMA`.                                                           | `InnoDB`      | No       | No       | Yes       |
| `auto-increment-offset` | The starting value of the auto-increment field when the table is created. Loading the table returns the next auto-increment value reported by the database, which can differ from the value specified at creation. | (none)        | No       | No       | Yes       |


:::note
Some MySQL storage engines, such as FEDERATED, are not enabled by default and require additional configuration to use. For example, to enable the FEDERATED engine, set federated=1 in the MySQL configuration file. Similarly, engines like ndbinfo, MRG_MYISAM, and PERFORMANCE_SCHEMA may also require specific prerequisites or configurations. For detailed instructions, 
refer to the [MySQL documentation](https://dev.mysql.com/doc/refman/8.0/en/federated-storage-engine.html).
:::

### Table Indexes

- Supports PRIMARY_KEY and UNIQUE_KEY.

:::note
The index name of the PRIMARY_KEY must be PRIMARY
[Create table index](https://dev.mysql.com/doc/refman/8.0/en/create-table.html)
:::

<Tabs groupId='language' queryString>
<TabItem value="json" label="JSON">

```json
{
  "indexes": [
    {
      "indexType": "primary_key",
      "name": "PRIMARY",
      "fieldNames": [["id"]]
    },
    {
      "indexType": "unique_key",
      "name": "id_name_uk",
      "fieldNames": [["id"] ,["name"]]
    }
  ]
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
Index[] indexes = new Index[] {
    Indexes.of(IndexType.PRIMARY_KEY, "PRIMARY", new String[][]{{"id"}}, Map.of()),
    Indexes.of(IndexType.UNIQUE_KEY, "id_name_uk", new String[][]{{"id"} , {"name"}}, Map.of()),
};
```

</TabItem>
</Tabs>

### Table Operations

Refer to [Manage Relational Metadata Using Gravitino](./manage-relational-metadata-using-gravitino.md#table-operations) for more details.

#### Alter Table Operations

Gravitino supports these table alteration operations:

- `RenameTable`
- `UpdateComment`
- `AddColumn`
- `DeleteColumn`
- `RenameColumn`
- `UpdateColumnType`
- `UpdateColumnPosition`
- `UpdateColumnNullability`
- `UpdateColumnComment`
- `UpdateColumnDefaultValue`
- `SetProperty`

:::info
 - You cannot submit the `RenameTable` operation at the same time as other operations.
 - If you update a nullability column to non-nullability, there may be compatibility issues.
:::
