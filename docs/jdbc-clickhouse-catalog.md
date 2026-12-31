---
title: "ClickHouse Catalog"
slug: "/jdbc-clickhouse-catalog"
keywords:
- jdbc
- clickhouse
- metadata
license: "This software is licensed under the Apache License version 2.0."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

Apache Gravitino can manage ClickHouse metadata through a JDBC catalog. This document describes the capabilities and limitations of the ClickHouse catalog, as well as the supported operations and properties for catalogs, schemas, and tables.

:::caution
ClickHouse catalog is not included in the standard Gravitino server distribution due to the large size of the ClickHouse JDBC driver and potential licensing issues. To use the ClickHouse catalog, you can build from source code, and refer to document [how-to-build](./how-to-build.md) for more details.
:::

## Catalog

### Catalog Capabilities

| Item              | Description                                                                                                                                                                                                   |
|-------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Scope             | One catalog maps to one ClickHouse instance                                                                                                                                                                   |
| Metadata/DDL      | Supports JDBC-based metadata management and DDL                                                                                                                                                               |
| Column defaults   | Supports column default values                                                                                                                                                                                |
| Drivers           | Requires user-provided ClickHouse JDBC driver in `${GRAVITINO_HOME}/catalogs/jdbc-clickhouse/libs`, download the jar from [link](https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.7.1/)        |
| Supported version | Tested with ClickHouse `24.8.14`, `25.8.14`, `25.11`, `26.8` and `26.11`. ClickHouse 25.10 and later need extra connection settings; see [ClickHouse 25.10 and later](#clickhouse-2510-and-later). Report to the community if something does not work as expected. |

### ClickHouse Server and JDBC Driver Compatibility Matrix

| ClickHouse version             | Supported ClickHouse JDBC driver versions |
|--------------------------------|-------------------------------------------|
| `24.8.x` (including `24.8.14`) | `0.7.1 ~ 0.8.4`                           |
| `25.8.x` (tested `25.8.14`)    | `0.7.1`                                   |
| `25.10` and later (tested `25.11`, `26.8`, `26.11`) | `0.7.1`, with the settings in [ClickHouse 25.10 and later](#clickhouse-2510-and-later) |

The `DATA_SKIPPING_VECTOR_SIMILARITY` index requires ClickHouse `25.8` or later. This feature-specific requirement does not change the compatibility baseline for other catalog capabilities.

:::tip
For other ClickHouse versions, the required JDBC driver version may be different.
Use your staging validation results and the official ClickHouse documentation as the final reference.
:::

#### ClickHouse 25.10 and later

ClickHouse 25.10 changed the default of `enable_http_compression` to `1`, and 26.9 changed the default
of `network_compression_method` to `ZSTD`. clickhouse-jdbc `0.7.1` cannot read such responses, so every
query fails with `java.io.IOException: Magic is not correct - expect [-126] but got [...]`, where the
last number depends on the server version. Restore the earlier defaults in `jdbc-url`:

```text
jdbc:clickhouse://localhost:8123?custom_settings=network_compression_method=LZ4,enable_http_compression=0
```

Alternatively, set `network_compression_method` to `LZ4` and `enable_http_compression` to `0` in the
server's user profile for the catalog's `jdbc-user`.

### Catalog Properties

See [JDBC catalog connection validation](./jdbc-catalog-connection-validation.md) for the default
validation behavior and SQL validation configuration for drivers without `Connection.isValid()` support.

Pass any JDBC pool property that Gravitino does not define by adding the `gravitino.bypass.` prefix (for example `gravitino.bypass.maxWaitMillis`). See [commons-dbcp configuration](https://commons.apache.org/proper/commons-dbcp/configuration.html) for details.

When using the JDBC catalog you must provide `jdbc-url`, `jdbc-driver`, `jdbc-user`, and `jdbc-password`. Common catalog properties are listed [here](./gravitino-server-config.md#catalog-properties-configuration); ClickHouse adds no extra catalog-scoped keys.

| Configuration item      | Description                                                                                                                                                                              | Default value | Required |
|-------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|
| `jdbc-url`              | JDBC URL, for example `jdbc:clickhouse://localhost:8123`                                                                                                                                 | (none)        | Yes      |
| `jdbc-driver`           | JDBC driver class, for example `com.clickhouse.jdbc.ClickHouseDriver`                                                                                                                    | (none)        | Yes      |
| `jdbc-user`             | JDBC user name                                                                                                                                                                           | (none)        | Yes      |
| `jdbc-password`         | JDBC password                                                                                                                                                                            | (none)        | Yes      |
| `jdbc.pool.min-size`    | Minimum pool size                                                                                                                                                                        | `2`           | No       |
| `jdbc.pool.max-size`    | Maximum pool size                                                                                                                                                                        | `10`          | No       |
| `jdbc.pool.max-idle`    | Maximum idle connections retained per catalog per server; capped by `jdbc.pool.max-size`; takes precedence over `gravitino.bypass.maxIdle`. Idle connections are not evicted by default. | `8`           | No       |
| `jdbc.pool.max-wait-ms` | The maximum Duration that the pool will wait for a connection to be returned; takes precedence over `gravitino.bypass.maxWaitMillis`.                                                    | `30000`       | No       |

### Create a ClickHouse Catalog

The following example creates a ClickHouse catalog with the required JDBC properties and optional connection pool settings. Note that the `jdbc-driver` class must be available in the Gravitino classpath (for example by placing the ClickHouse JDBC driver JAR in `${GRAVITINO_HOME}/catalogs/jdbc-clickhouse/libs`).
Description about some of the properties:
- provider: must be `jdbc-clickhouse` for Gravitino to recognize the catalog as ClickHouse;
- type: must be `RELATIONAL` since ClickHouse is a relational database; 


<Tabs groupId="language" queryString>
<TabItem value="shell" label="Shell">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
-H "Content-Type: application/json" -d '{
  "name": "ck",
  "type": "RELATIONAL",
  "comment": "ClickHouse catalog",
  "provider": "jdbc-clickhouse",
  "properties": {
    "jdbc-url": "jdbc:clickhouse://localhost:8123",
    "jdbc-driver": "com.clickhouse.jdbc.ClickHouseDriver",
    "jdbc-user": "default",
    "jdbc-password": "password"
  }
}' http://localhost:8090/api/metalakes/metalake/catalogs
```

</TabItem>
<TabItem value="java" label="Java">

```java
GravitinoClient client = GravitinoClient.builder("http://localhost:8090")
    .withMetalake("metalake")
    .build();

Map<String, String> ckProps = ImmutableMap.<String, String>builder()
    .put("jdbc-url", "jdbc:clickhouse://localhost:8123")
    .put("jdbc-driver", "com.clickhouse.jdbc.ClickHouseDriver")
    .put("jdbc-user", "default")
    .put("jdbc-password", "password")
    .build();

Catalog catalog =
    client.createCatalog("ck", Catalog.Type.RELATIONAL, "jdbc-clickhouse", "ClickHouse catalog", ckProps);
```

</TabItem>
</Tabs>

See [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#catalog-operations) for other catalog operations.

## Schema

### Schema Capabilities

| Item         | Description                                                        |
|--------------|--------------------------------------------------------------------|
| Mapping      | Gravitino schema maps to a ClickHouse database                     |
| Operations   | Create / drop / load / list (ClickHouse supports cascade drop)     |
| Comments     | Schema comments supported                                          |
| Cluster mode | Optional `ON CLUSTER` for creation when `cluster-name` is provided |

### Schema Properties

| Property Name  | Description                                                                        | Default Value | Required | Immutable |
|----------------|------------------------------------------------------------------------------------|---------------|----------|-----------|
| `on-cluster`   | Use `ON CLUSTER` when creating the database                                        | `false`       | No       | No        |
| `cluster-name` | Cluster name used with `ON CLUSTER` (must align with table-level cluster settings) | (none)        | No       | No        |

:::warning
**Cluster properties only reflect Gravitino-managed schemas.** Gravitino embeds the cluster name inside the schema's `COMMENT` field at creation time (because `SHOW CREATE DATABASE` does not include `ON CLUSTER` for standard Atomic databases). Schemas created outside Gravitino will not have this metadata, so `on-cluster` and `cluster-name` will be absent when loaded, and `DROP SCHEMA` will not propagate `ON CLUSTER` to other cluster nodes.
:::

### Create a Schema

<Tabs groupId="language" queryString>
<TabItem value="shell" label="Shell">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
-H "Content-Type: application/json" -d '{
  "name": "sales",
  "comment": "Sales database",
  "properties": {
    "on-cluster": "true",
    "cluster-name": "ck_cluster"
  }
}' http://localhost:8090/api/metalakes/metalake/catalogs/ck/schemas
```

</TabItem>
<TabItem value="java" label="Java">

```java
Catalog catalog = client.loadCatalog("ck");
Schema schema = catalog.asTableCatalog()
    .createSchema("sales", "Sales database",
        ImmutableMap.of("on-cluster", "true", "cluster-name", "ck_cluster"));
```

</TabItem>
</Tabs>

See [Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md#schema-operations) for more schema operations.

## Table

### Table Capabilities

| Area                | Details                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
|---------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Mapping             | Gravitino table maps to a ClickHouse table                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Engines             | **MergeTree family** (`MergeTree` default, `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`, `CollapsingMergeTree`, `VersionedCollapsingMergeTree`, `GraphiteMergeTree`): fully supported, data persists across restarts. **Log family** (`TinyLog`, `StripeLog`, `Log`): supported, data and table definition persist across restarts. **`Null`**: supported, table persists, data is always discarded by design. **`Set`**: supported, table definition persists. **`Memory`**: ⚠️ table definition persists but data is lost on ClickHouse restart (volatile). **Distributed**: cluster mode with remote database/table and sharding key. **Not directly creatable via Gravitino** (`Join`, `Buffer`, `View`, `KeeperMap`, `File`): require parameterized ENGINE clauses or external dependencies not supported by the CREATE TABLE API. |
| Ordering/Partition  | MergeTree-family requires exactly one `ORDER BY` column; `PARTITION BY` supports single-column identity and the function expressions listed below. Other engines reject `ORDER BY`/`PARTITION BY`.                                                                                                                                                                                                                                                                                    |
| Indexes             | Primary key; data-skipping indexes `DATA_SKIPPING_MINMAX`, `DATA_SKIPPING_BLOOM_FILTER`, `DATA_SKIPPING_SET`, `DATA_SKIPPING_NGRAMBFV1`, `DATA_SKIPPING_TOKENBFV1`, and `DATA_SKIPPING_VECTOR_SIMILARITY` (configurable granularity via `Index.properties()`). Legacy `DATA_SKIPPING_ANNOY` and `DATA_SKIPPING_USEARCH` definitions can be read as metadata only.                                                                                                                                                                |
| Distribution        | Gravitino enforces `Distributions.NONE`; no custom distribution strategies.                                                                                                                                                                                                                                                                                                                                                                                               |
| Column defaults     | Supported.                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Unsupported         | Engine and connector-owned property changes after creation; mixing table setting changes with schema changes; auto-increment columns.                                                                                                                                                                                                                                                                                                                                    |

Projection round-trip requires `system.projections` (ClickHouse 24.9 or later) and supports
safely reconstructable `Normal` and `Aggregate` definitions on these non-replicated MergeTree-family
engines: `MergeTree`, `ReplacingMergeTree`, `SummingMergeTree`, `AggregatingMergeTree`,
`CollapsingMergeTree`, `VersionedCollapsingMergeTree`, and `GraphiteMergeTree`. Projection-level
`WHERE` filters, lightweight `_part_offset` projections, and compact `PROJECTION ... INDEX` syntax
are outside this scope. If projection validation rejects any definition or setting, `loadTable` logs
a warning and omits the entire `clickhouse.projections` property while loading the other table
metadata. Recreating a table from that metadata omits all source projections, including otherwise
supported ones.

ClickHouse 24.9 does not expose the system table's optional `settings` column; when a newer server
exposes it, safely reconstructable projection settings are preserved. ClickHouse 24.8 projection
round-trip is deferred, while ordinary catalog metadata loading remains supported. Projection data
is not copied or materialized, and Gravitino does not manage projection `ALTER TABLE` operations.

### Table Column Types

| Gravitino Type      | ClickHouse Type                        |
|---------------------|----------------------------------------|
| `Byte`              | `Int8`                                 |
| `Unsigned Byte`     | `UInt8`                                |
| `Short`             | `Int16`                                |
| `Unsigned Short`    | `UInt16`                               |
| `Integer`           | `Int32`                                |
| `Unsigned Integer`  | `UInt32`                               |
| `Long`              | `Int64`                                |
| `Unsigned Long`     | `UInt64`                               |
| `Float`             | `Float32`                              |
| `Double`            | `Float64`                              |
| `Decimal(p,s)`      | `Decimal(p,s)`                         |
| `String`            | `String`                               |
| `FixedChar(n)`      | `FixedString(n)`                       |
| `Date`              | `Date`                                 |
| `Timestamp[(p)]`    | `DateTime` (precision defaults to `0`) |
| `BOOLEAN`           | `Bool`                                 |
| `UUID`              | `UUID`                                 |

Other ClickHouse types are exposed as [External Type](./tables-and-views.md#external-type).
`VarChar(n)` is rejected when creating or adding a column because ClickHouse cannot enforce its length limit.
Use `String` for unlimited text or `FixedChar(n)` for fixed-length values.
In the REST API and JSON payloads, `FixedChar(n)` is written as `char(n)`, for example `"type": "char(10)"`.
By default, ClickHouse rejects `FixedString(n)` with `n` greater than 256 unless the server setting
`allow_suspicious_fixed_string_types` is set to `1`.

Literal column default values are checked against the column type before the DDL is sent, because
ClickHouse does not validate them when creating or altering a table. Integer defaults must be in the
range of the type, `Decimal(p,s)` defaults must fit the precision, `Date` defaults must be between
`1970-01-01` and `2149-06-06`, `UUID` defaults must be valid UUID strings, and `Float`/`Double`
defaults must be numbers. Default values of other types, such as `Timestamp`, are not checked.

### Table Properties

:::note
- `settings.*` keys are passed to the ClickHouse `SETTINGS` clause during CREATE TABLE. Their
  values use ClickHouse scalar literal text: numbers and booleans are unquoted, while strings must
  be valid single-quoted literals.
- ALTER TABLE supports setting or resetting table-level `settings.*` properties. A request may
  contain multiple setting operations of the same form, but cannot mix set and remove operations
  or combine settings with schema, comment, or index changes.
- The `engine` value is immutable after creation.
- `clickhouse.projections` is an immutable structured property for preserving projection names,
  types, queries, and safely reconstructable settings during CREATE TABLE. The `settings` object is
  empty on ClickHouse 24.9, whose `system.projections` table has no `settings` column.
:::

:::warning
**Cluster properties only reflect Gravitino-managed objects.**
ClickHouse does not persist `ON CLUSTER` information in `SHOW CREATE TABLE` or `SHOW CREATE DATABASE` output for non-Replicated objects. Gravitino works around this by embedding the cluster name in the object's `COMMENT` field at creation time and reading it back on load/drop.

This means:
- **Gravitino-created databases and tables**: `on-cluster` and `cluster-name` properties are accurate.
- **Databases or tables created outside Gravitino** (e.g., via ClickHouse client, migration scripts, or other tools): `on-cluster` will be `false` and `cluster-name` will be absent, regardless of whether the object was actually created `ON CLUSTER`. Subsequent `DROP DATABASE` / `DROP TABLE` operations performed through Gravitino will **not** include `ON CLUSTER`, which may leave orphan objects on non-coordinating cluster nodes.

If you need Gravitino to manage an existing cluster database or table, recreate it through the Gravitino API so the cluster metadata is properly embedded.
:::

:::warning
**Memory engine data volatility**: Tables created with `engine=Memory` store data in RAM only. After a ClickHouse server restart the table definition persists (Gravitino's `loadTable` succeeds), but all data is permanently lost. Gravitino metadata and ClickHouse remain consistent at the schema level, but users are responsible for repopulating data after restarts. Consider using `TinyLog`, `StripeLog`, or a MergeTree-family engine if data durability is required.
:::

| Property Name             | Description                                                                                                                                                   | Default Value | Required | Reserved | Immutable |
|---------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|----------|----------|-----------|
| `engine`                  | Table engine (for example `MergeTree`, `ReplacingMergeTree`, `Distributed`, `Memory`, etc.)                                                                   | `MergeTree`   | No       | No       | Yes       |
| `graphite.config`         | Name of the `<graphite_rollup>` configuration element used by `GraphiteMergeTree`                                                                             | (none)        | No\*\*\* | No       | No        |
| `engine_parameters`       | Parameters for supported parameterized MergeTree engines                                                                                                      | (none)        | No       | No       | No        |
| `cluster-name`            | Cluster name used with `ON CLUSTER` and Distributed engine                                                                                                    | (none)        | No\*     | No       | No        |
| `on-cluster`              | Use `ON CLUSTER` when creating the table                                                                                                                      | (none)        | No       | No       | No        |
| `cluster-remote-database` | Remote database for `Distributed` engine                                                                                                                      | (none)        | No\*\*   | No       | No        |
| `cluster-remote-table`    | Remote table for `Distributed` engine                                                                                                                         | (none)        | No\*\*   | No       | No        |
| `cluster-sharding-key`    | Sharding key for `Distributed` engine (expression allowed; referenced columns must be non-null integral)                                                      | (none)        | No\*\*   | No       | No        |
| `settings.<name>`         | ClickHouse engine setting forwarded as `SETTINGS <name>=<scalar-literal>`; supports settings-only set or remove requests after creation                       | (none)        | No       | No       | No        |
| `partition-key`           | ClickHouse's canonical native partition expression (from `system.tables.partition_key`). Read-only; always present on load, empty string means unpartitioned. | `""`          | No       | Yes      | Yes       |
| `clickhouse.projections`  | Structured projection definitions read from `system.projections`; used to recreate definitions during CREATE TABLE. Read-only after creation.                 | (none)        | No       | No       | Yes       |

The `clickhouse.projections` value is a JSON array. Projection setting values are strings containing
supported ClickHouse scalar literals.

```json
[
  {
    "name": "by_event_date",
    "type": "Normal",
    "query": "SELECT event_date, id ORDER BY event_date, id",
    "settings": {}
  }
]
```

\* Required when `on-cluster=true` or `engine=Distributed`.  
\*\* Required when `engine=Distributed`.
\*\*\* Required when `engine=GraphiteMergeTree`.

The `engine_parameters` property applies to `ReplacingMergeTree`, `SummingMergeTree`, `CollapsingMergeTree`, and `VersionedCollapsingMergeTree`. Values are restored when loading these tables and must be provided without outer parentheses. For `GraphiteMergeTree`, use `graphite.config` instead.

### Table Indexes

- `PRIMARY_KEY`
- Data-skipping indexes:
  - `DATA_SKIPPING_MINMAX` (default `GRANULARITY 1`)
  - `DATA_SKIPPING_BLOOM_FILTER` (default `GRANULARITY 1`)
  - `DATA_SKIPPING_SET` (default `GRANULARITY 1`, plus configurable `set(N)` max values)
  - `DATA_SKIPPING_NGRAMBFV1` (`GRANULARITY` customizable via `Index.properties()`, default 1; requires `ngram_size`, `bloom_filter_size`, `hash_functions`, `random_seed` in `Index.properties()`)
  - `DATA_SKIPPING_TOKENBFV1` (`GRANULARITY` customizable via `Index.properties()`, default 1; requires `bloom_filter_size`, `hash_functions`, `random_seed` in `Index.properties()`)
  - `DATA_SKIPPING_TEXT` (native ClickHouse text indexes are recognized when loading a table; `tokenizer` is exposed as `tokens` or `ngrams`, with `ngram_size` from 1 to 8 for `ngrams`; creating or altering text indexes through Gravitino is not supported yet)
  - `DATA_SKIPPING_VECTOR_SIMILARITY` (requires ClickHouse 25.8+; default `GRANULARITY 100000000`; requires `type=hnsw`, `distance_function`, and `dimensions` in `Index.properties()`)

  `DATA_SKIPPING_VECTOR_SIMILARITY` supports `distance_function` values `L2Distance` and `cosineDistance` on ClickHouse 25.8+. Optional properties are `quantization` (`f64`, `f32`, `f16`, `bf16`, `i8`, or `b1`; default `bf16`), `hnsw_max_connections_per_layer` (default 32), and `hnsw_candidate_list_size_for_construction` (default 128). A value of 0 for either HNSW numeric property requests the ClickHouse default. Custom `granularity` must be a positive integer. See the [ClickHouse vector similarity index documentation](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/annindexes) for server-side vector-column restrictions.

  When adding a data-skipping index to an existing table through Gravitino's `ALTER TABLE ADD INDEX`, existing data parts are not synchronously backfilled, and Gravitino does not issue a materialization command. To materialize the index on existing data, run `ALTER TABLE <table> MATERIALIZE INDEX <index_name>` directly in ClickHouse. This can take time, especially for vector indexes; ClickHouse may also materialize indexes during later background merges, depending on its settings.

  - Legacy `DATA_SKIPPING_ANNOY` and `DATA_SKIPPING_USEARCH` metadata read from ClickHouse versions that expose these definitions. Their reported type expression is retained in `clickhouse_type_full`.
  - Annoy parameters are exposed as `annoy_distance_function` (`L2Distance` or `cosineDistance`) and `annoy_trees`. USearch parameters are exposed as `usearch_distance_function` (`L2Distance` or `cosineDistance`) and `usearch_scalar_kind` (`f64`, `f32`, `f16`, or `i8`). Only parameters present in the reported expression are materialized; omitted parameters are not inferred. Empty parameter lists and bare legacy type names are valid metadata forms.
  - These index types are metadata-only: Gravitino rejects CREATE TABLE definitions, ALTER TABLE ADD INDEX requests, and table recreation that use them. They do not provide insert or vector-search support. Gravitino does not automatically migrate them to `vector_similarity`; any migration must be explicit.

  Custom `GRANULARITY` can be specified via the `Index.properties()` API (key `granularity`, value must be a positive integer). For `DATA_SKIPPING_SET`, the max unique values can be configured via `set_max_values` (non-negative integer). If not specified, the defaults above apply.

  On ClickHouse versions without `system.data_skipping_indices.type_full`, Gravitino falls back to the legacy metadata query. If the legacy `type` value does not include the bloom-filter parameters, the index type and fields are preserved but the required parameter properties cannot be reconstructed; provide the properties explicitly before recreating the table.

  The legacy fallback query may return only the bare `annoy` or `usearch` type name. Gravitino preserves that reported name without a parsing warning; parameter properties remain absent because the server did not expose them.

  For `DATA_SKIPPING_VECTOR_SIMILARITY`, Gravitino restores parameters from the legacy `type` value when present. If the legacy value is bare and cannot provide the required parameters, the index is skipped with a warning.

  ClickHouse 26.4 and later can create native `vector_similarity` indexes with `dotProduct`. Gravitino skips native vector indexes with unsupported parameter values, including `dotProduct`, and logs a warning when loading the table. Skipped indexes are absent from the returned table metadata and will not be recreated from it. Creating or adding a `dotProduct` vector index through Gravitino remains unsupported.

  ClickHouse data-skipping indexes whose field expressions cannot be represented as Gravitino field names, such as `lower(name)` or `name + 1`, are skipped with a warning when the table is loaded and are not recreated. Direct column references and tuples containing only column references remain supported.

  ClickHouse legacy Annoy and USearch indexes with unrepresentable field expressions are also omitted with an explicit warning. The Gravitino index API does not represent arbitrary index expressions.

### Partitioning, Sorting, and Distribution

- `ORDER BY`: required for MergeTree-family engines and only columns identity are supported;
   - Accept format: `id`, `(id, name)`, `(func(id), name)`, `func(id)`;
   - Reject format: `(id + 1)`, `(func(id) + 1)`, etc.

- `PARTITION BY`: single-column identity and some functions are supported only, and only for MergeTree-family engines. For example `PARTITION BY created_at`, `PARTITION BY toYYYYMM(created_at)`, `PARTITION BY toStartOfWeek(created_at)`, `PARTITION BY toStartOfMonth(created_at)`, `PARTITION BY toStartOfQuarter(created_at)`, and `PARTITION BY toStartOfYear(created_at)` are supported, but `PARTITION BY (created_at + 1)` is not supported.
   In all, the following partitioning expressions are supported:
   - Identity: `PARTITION BY column_name`
   - Functions: `PARTITION BY toYYYYMMDD(column_name)`, `PARTITION BY toYear(column_name)`, `PARTITION BY toYYYYMM(column_name)`, `PARTITION BY toStartOfWeek(column_name)`, `PARTITION BY toStartOfMonth(column_name)`, `PARTITION BY toStartOfQuarter(column_name)`, and `PARTITION BY toStartOfYear(column_name)`. Other function expressions are not supported as structured transforms.
   - `toStartOfWeek(column_name)` uses ClickHouse's default mode `0` (Sunday start) and the server timezone. Calls with an explicit mode or timezone are not structured.
   - Not support: `PARTITION BY (column_name + 1)`, `PARTITION BY (toYear(column_name) + 1)`, etc. (Note: ClickHouse itself does support arbitrary partitioning expressions, but Gravitino supports only the above patterns for partitioning). 

   Day transforms generate `toYYYYMMDD(column_name)` (integer day keys). Legacy `toDate` keys on `Date` columns remain readable as day transforms, but recreating a table from them canonicalizes the key to `toYYYYMMDD`; this changes the native key type and partition IDs. It does not alter existing tables. Unary `toDate` wrappers inside year/month/day expressions are unwrapped on load only for columns whose native type is `Date`. Other input types (including `DateTime`, whose conversion can cross the epoch boundary in non-UTC timezones), `toDateTime`, explicit timezones, multi-argument conversions and arbitrary wrappers retain only the native expression, since removing a conversion can change values or make recreated SQL invalid.

   The patterns above apply when creating a table. When loading a table, Gravitino preserves ClickHouse's canonical native partition expression (as returned by `system.tables.partition_key`) in the read-only `partition-key` property. An arbitrary native expression is therefore retained on load even when it cannot be mapped to one of the supported `Transform`s; in that case `Table.partitioning()` is empty and the full expression is exposed through `partition-key`.

- Distribution: fixed to `Distributions.NONE`. For a `Distributed` engine table, you can specify the sharding key and remote database/table through table properties to fulfill the same use cases. We will later consider adding more flexible distribution strategies if there is demand.

### Create a Table

The following example creates a `MergeTree` table with `ORDER BY`, partitioning, indexes, comments, and properties including `ON CLUSTER`. Note that the `engine` property is required for MergeTree-family tables, and that the cluster properties must align with the schema-level cluster settings if `on-cluster=true`.

This is a create table statement that would be executed in ClickHouse to create the corresponding table:
```sql
CREATE TABLE sales.orders ON CLUSTER ck_cluster (
  order_id Int32,
  user_id Int32,
  amount Decimal(18,2),
  created_at DateTime,
  primary key (order_id),
) ENGINE = MergeTree order BY order_id PARTITION BY created_at;

```

The same table can be created through the API as follows:

<Tabs groupId="language" queryString>
<TabItem value="shell" label="Shell">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
-H "Content-Type: application/json" -d '{
  "name": "orders",
  "comment": "Orders table",
  "columns": [
    {"name": "order_id", "type": "int", "nullable": false},
    {"name": "user_id", "type": "int", "nullable": false},
    {"name": "amount", "type": "decimal(18,2)", "nullable": false},
    {"name": "created_at", "type": "timestamp", "nullable": false}
  ],
  "properties": {
    "engine": "MergeTree",
    "on-cluster": "true",
    "cluster-name": "ck_cluster"
  },
  "sortOrders": [
    {"expression": "order_id", "direction": "ASCENDING"}
  ],
  "partitioning": ["created_at"],
  "indexes": [
    {"indexType": "primary_key", "name": "pk_order", "fieldNames": [["order_id"]]}
  ]
}' http://localhost:8090/api/metalakes/metalake/catalogs/ck/schemas/sales/tables
```

</TabItem>
<TabItem value="java" label="Java">

```java
TableCatalog tableCatalog = client.loadCatalog("ck").asTableCatalog();

Column[] columns = new Column[] {
    Column.of("order_id", Types.IntegerType.get(), "Order ID", false),
    Column.of("user_id", Types.IntegerType.get(), "User ID", false),
    Column.of("amount", Types.DecimalType.of(18, 2), "Amount", false),
    Column.of("created_at", Types.TimestampType.withoutTimeZone(), "Created time", false)
};

Index[] indexes =
    new Index[] {Indexes.of(Index.IndexType.PRIMARY_KEY, "pk_order", new String[][] {{"order_id"}})};

SortOrder[] sortOrders =
    new SortOrder[] {SortOrder.builder("order_id").withDirection(SortDirection.ASCENDING).build()};

Transform[] partitions = new Transform[] {Transforms.identity("created_at")};

tableCatalog.createTable(
    NameIdentifier.of("sales", "orders"),
    columns,
    "Orders table",
    ImmutableMap.of("engine", "MergeTree", "on-cluster", "true", "cluster-name", "ck_cluster"),
    partitions,
    Distributions.NONE,
    indexes,
    sortOrders);
```

</TabItem>
</Tabs>

### Table Operations

Supported:
- Create table with engine, `ORDER BY`, optional partition, indexes, comments, default values, and `SETTINGS`.
- Add column (with nullable flag, default, comment, position).
- Rename column.
- Update column type/comment/default/position/nullability.
- Delete columns (with `IF EXISTS` support).
- Add and drop data-skipping indexes; configure custom `GRANULARITY`, `set(N)`, and `ngrambf_v1`/`tokenbf_v1` Bloom-filter parameters via `Index.properties()`. Adding/dropping primary key is not supported.
- Update table comment.
- Modify table-level `settings.*` properties with `MODIFY SETTING` and reset them with `RESET SETTING`. Each request must contain only set operations or only remove operations.

Unsupported:
- Changing engine after creation.
- Altering non-`settings.*` table properties.
- Mixing settings with schema/comment/index changes, or mixing setting modifications and resets in one request.
- Column-level SETTINGS and quoted-comma SETTINGS load/recreate round-trip.
- Auto-increment columns.

See [Manage Relational Metadata Using Gravitino](./manage-relational-metadata-using-gravitino.md#table-operations) for common JDBC semantics.
