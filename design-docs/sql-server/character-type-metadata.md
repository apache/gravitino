<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# SQL Server character type metadata

[Issue #13585](https://github.com/apache/gravitino/issues/13585) uses SQL Server as a motivating case.
There is no SQL Server catalog in the current Gradle build. This investigation depends on the shared
character-type API in [PR #14346](https://github.com/apache/gravitino/pull/14346). A native JDBC
catalog is a separate deliverable.

## Proposed mapping

| SQL Server declaration | Gravitino type | Meaning of the declared length |
| --- | --- | --- |
| `CHAR(n)` | `FixedCharType` | Bytes, 1–8,000 |
| `VARCHAR(n)` | `VarCharType` | Bytes, 1–8,000, including UTF-8 collations |
| `NCHAR(n)` | `FixedCharType` | Two-byte units, 1–4,000 |
| `NVARCHAR(n)` | `VarCharType` | Two-byte units, 1–4,000 |
| `VARCHAR(MAX)`, `NVARCHAR(MAX)` | `StringType` | Preserve the native family through the charset; no length field |

For example, `VARCHAR(100)` and `NVARCHAR(100)` can share the same collation while using
`windows-1252` and `UTF-16`, respectively. The named collation and the charset together preserve
what is needed to re-create these two columns. National types under legacy collations use UCS-2.
The connector must account for versioned collations that support supplementary characters
without an `_SC` suffix. [Microsoft's collation and Unicode reference](https://learn.microsoft.com/en-us/sql/relational-databases/collations/collation-and-unicode-support/).

Read the native type name, byte length, and effective collation in one metadata lookup keyed by
schema and table. Join `sys.columns` to `sys.types` on `user_type_id` so user-defined aliases
remain distinguishable from built-in types. For finite national types divide `max_length` by two.
Handle `max_length = -1` before dividing. For built-in non-national types, look up the code page
via `COLLATIONPROPERTY` and map supported code pages explicitly. Preserve the effective
collation even when it matches the database default so that a copy into a different database
can reproduce it. Keep aliases and deprecated `TEXT`/`NTEXT` outside the initial mapping.
[Column metadata](https://learn.microsoft.com/en-us/sql/relational-databases/system-catalog-views/sys-columns-transact-sql).
[COLLATIONPROPERTY](https://learn.microsoft.com/en-us/sql/t-sql/functions/collation-functions-collationproperty-transact-sql).

## CREATE and ALTER

- Use the requested charset to select the native family and verify that it agrees with the
  supplied collation, or with the destination's default when no collation is supplied.
  Preserve collations as catalog-validated names. Define the default for unattributed types
  when the new catalog's DDL contract is reviewed.
- For a length-only ALTER, load the current native family, effective collation, and
  nullability, then put all three in the generated declaration. SQL Server can assign the
  database default collation when ALTER omits it.
- Keep byte and two-byte-unit lengths specific to this connector. A cross-catalog copy
  needs an explicit target length policy. A field with a four-byte budget can hold one
  supplementary Unicode character in UTF-8, and that same character uses two units in
  a national field.

[SQL Server ALTER TABLE reference](https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-table-transact-sql).

## Verification and remaining work

The focused Java test in `TestJsonUtils` checks that the shared JSON representation
distinguishes fixed, bounded variable, and unbounded national and non-national character
types, retains a UTF-8 type's declared byte length, and preserves plain varchar JSON.
Run it with `./gradlew :common:test --tests '*TestJsonUtils'`.

The [SQL Server fixture](character-type-metadata.sql) checks observed native metadata,
the byte usage of one supplementary character in both encodings, and an explicit
`ALTER COLUMN` against a SQL Server 2019 or later test database. Run it with
`sqlcmd -b -S <server> -d <test-database> -i design-docs/sql-server/character-type-metadata.sql`
using the test server's authentication settings. It uses connection-local temporary tables.

The fixture passed on SQL Server 2022 Developer Edition (16.0.4335.5) in two
databases, one using `SQL_Latin1_General_CP1_CI_AS` and one using
`Latin1_General_100_BIN2_UTF8` as its default collation.

Before implementing the JDBC catalog, confirm the charset naming, default behavior
for unattributed types, and supported SQL Server versions. Then add full JDBC
CREATE → LOAD → ALTER → LOAD integration tests, including a copy into a database with a
different default collation and a legacy collation without supplementary character support.

## Connector boundaries

A SQL Server module could reuse `JdbcCatalog`, `JdbcCatalogOperations`, and the JDBC
metadata-loading hooks in `JdbcTableOperations`. It would need its own provider,
schema mapping, type converter, and T-SQL statements. The ClickHouse contributed
catalog shows the Gradle and provider registration pattern. The generic read-only JDBC
catalog proposed in [#11453](https://github.com/apache/gravitino/issues/11453) would not cover
the SQL Server CREATE and ALTER requirements.

PostgreSQL is the next existing JDBC catalog to investigate. Its converter currently uses
character lengths without collation metadata. Encoding is selected per database, while
collation can vary per column, so a PostgreSQL implementation needs a per-column collation
lookup and schema-qualified collation names.
[PostgreSQL character types](https://www.postgresql.org/docs/16/datatype-character.html).
[PostgreSQL encodings](https://www.postgresql.org/docs/15/multibyte.html).
[PostgreSQL column metadata](https://www.postgresql.org/docs/15/catalog-pg-attribute.html).

Review the supported operations for Doris, StarRocks, and other JDBC catalogs separately
before carrying over either database's defaults. Spark, Flink, and Trino require their
own representation decisions before they can preserve these semantics on writes.
