---
title: "SQL Server Catalog"
slug: "/jdbc-sqlserver-catalog"
keywords:
- jdbc
- SQL Server
- collation
license: "This software is licensed under the Apache License version 2."
---

The contributed provider `jdbc-sqlserver` exposes the schemas and tables of one SQL
Server database. Select the database in the JDBC URL. The integration tests run on
SQL Server 2022.

## Catalog properties

| Property | Description |
| --- | --- |
| `jdbc-url` | SQL Server JDBC URL, for example `jdbc:sqlserver://db.example.com:1433;databaseName=sales;encrypt=true`. |
| `jdbc-user` | Database login with access to the target schemas and permissions for the DDL it will perform. |
| `jdbc-password` | Password for the database login. |
| `jdbc-driver` | Optional driver override. Defaults to `com.microsoft.sqlserver.jdbc.SQLServerDriver`. |

Use a SQL Server certificate trusted by the Gravitino JVM for encrypted production
connections. See the [common JDBC and catalog configuration](./gravitino-server-config.md#catalog-properties-configuration).

## Schemas and tables

The catalog can create, list, and load schemas and drop empty schemas. It can create,
load, list, rename, and drop tables. Supported table changes include adding, dropping,
and renaming columns, changing their type or nullability, and updating comments and
supported defaults. A batch of table changes runs in one SQL Server transaction.

The catalog reads and creates primary and unique key constraints. It supports IDENTITY
on integral columns at creation and preserves table and column comments through SQL
Server's `MS_Description` extended property. Leave Gravitino's identifier marker in
schema and table descriptions.

Views, cascading schema drop, generated column definitions, changes to identity or key
constraints, table partitioning, distribution, sort order, and standalone indexes are
outside this catalog's current scope. User-defined alias types and unmapped native
types can be loaded as external types. DDL writes supported Gravitino types and literal
defaults. Other native default expressions are exposed as unparsed metadata.

## Character types and collation

| SQL Server type | Gravitino type | Declared length |
| --- | --- | --- |
| `CHAR(n)` / `NCHAR(n)` | `FixedCharType` | Bytes for `CHAR`, two-byte units for `NCHAR`. |
| `VARCHAR(n)` / `NVARCHAR(n)` | `VarCharType` | Bytes for `VARCHAR`, two-byte units for `NVARCHAR`. |
| `VARCHAR(MAX)` / `NVARCHAR(MAX)` | `StringType` | Unbounded declaration. |

Gravitino reports the effective SQL Server collation and charset for built-in character
columns, including those that inherit the database default. For non-national types,
the charset is `UTF-8`, `windows-1250` through `windows-1258`, or `CP<code-page>`.
For national types, the catalog reports `UTF-16` under supplementary-character
collations or `UCS-2` under legacy collations.

When creating a plain character type without attributes, SQL Server uses the non-national
family and the database's default collation. Use `UTF-16` or `UCS-2` to request the
national family. Specify a SQL Server collation when the database default does not match
the requested charset. Widening an existing character column without attributes retains
its native family and collation. The destination database must support the original
collation when recreating a table.

For example, `Types.VarCharType.of(100, "UTF-16", "Latin1_General_100_CI_AS_SC")`
creates an `NVARCHAR(100)` column. Its declaration reserves 100 two-byte units. A
supplementary Unicode character uses two units. See [SQL Server collation and Unicode support](https://learn.microsoft.com/en-us/sql/relational-databases/collations/collation-and-unicode-support/).

## Integration tests

Run the integration tests against a disposable Developer instance. Set
`GRAVITINO_SQLSERVER_ACCEPT_EULA=Y` to let Testcontainers start one, or set
`GRAVITINO_SQLSERVER_TEST_ENDPOINT` to the host and port of an existing test instance
and `GRAVITINO_SQLSERVER_TEST_PASSWORD` to its `sa` password. The suite creates and
drops two uniquely named test databases.

`./gradlew :catalogs-contrib:catalog-jdbc-sqlserver:test --tests '*CatalogSqlServerIT' -PskipDockerTests=false`
