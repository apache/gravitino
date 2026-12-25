---
title: "Manage Semantic Model Metadata"
slug: "/manage-semantic-model-metadata-using-gravitino"
keyword: "semantic model management, semantic metadata, Ossie, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

This page covers the Gravitino API for Semantic Models. For what a model contains, how its sources
are validated, and how it relates to tables and views, see [Semantic Models](./semantic-models.md).
For creating the catalog and schema a model lives in, see
[Manage Catalogs and Schemas](./manage-catalogs-and-schemas.md).

## Before You Start

The examples use the `2.0.0` server and clients. They assume:

* A server at `http://localhost:8090` and an existing metalake named `example`.
* A relational catalog named `sales`, with a schema named `mart`.
* An existing source table `sales.mart.orders` with `order_id`, `customer_id`, and `order_amount` columns.
* An existing source table `sales.mart.customers` with `customer_id` and `customer_code` columns.

See [Manage Relational Metadata](./manage-relational-metadata-using-gravitino.md) to create the
source tables. Add the credentials required by your deployment as described in
[Authentication](./security/how-to-authenticate.md). With authorization enabled, the caller also
needs the [model and source privileges](#ownership-and-privileges).

Choose one language tab and follow its examples. Each language manages the same model names, so
running create or import again in another language reports that the model already exists.
Run the [drop examples](#drop-a-semantic-model) when you have finished.

Java and Python model identifiers are relative to the loaded catalog (`schema.model`). Dataset
sources use `catalog.schema.object` within the same metalake. For SDK configuration, see
[Client Setup](./how-to-use-gravitino-client.md) and [Python Client](./how-to-use-python-client.md).

<details>
<summary>Java and Python client setup and imports</summary>

Place the operation snippets inside the client block below. The block closes the client when
finished; Java file operations also require the calling method to handle or declare `IOException`.

<Tabs groupId='language' queryString>
<TabItem value="java" label="Java">

```java
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.Function;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.semantic.DataType;
import org.apache.gravitino.semantic.Dataset;
import org.apache.gravitino.semantic.DialectExpression;
import org.apache.gravitino.semantic.Dialects;
import org.apache.gravitino.semantic.Expression;
import org.apache.gravitino.semantic.Field;
import org.apache.gravitino.semantic.Metric;
import org.apache.gravitino.semantic.OssieDocument;
import org.apache.gravitino.semantic.OssieFormat;
import org.apache.gravitino.semantic.Relationship;
import org.apache.gravitino.semantic.SemanticModel;
import org.apache.gravitino.semantic.SemanticModelCatalog;
import org.apache.gravitino.semantic.SemanticModelChange;
import org.apache.gravitino.semantic.SemanticModelDefinition;
import org.apache.gravitino.semantic.SemanticModelMetric;
import org.apache.gravitino.semantic.SemanticModelRevision;

try (GravitinoClient client = GravitinoClient.builder("http://localhost:8090")
    .withMetalake("example").build()) {
  Catalog catalog = client.loadCatalog("sales");
  SemanticModelCatalog models = catalog.asSemanticModelCatalog();
  NameIdentifier ident = NameIdentifier.of("mart", "sales_model");

  // Run the Java operation examples here.
}
```

</TabItem>
<TabItem value="python" label="Python">

```python
from pathlib import Path

from gravitino import GravitinoClient, NameIdentifier
from gravitino.api.semantic.data_type import DataType
from gravitino.api.semantic.dataset import Dataset
from gravitino.api.semantic.dialect_expression import DialectExpression
from gravitino.api.semantic.dialects import Dialects
from gravitino.api.semantic.expression import Expression
from gravitino.api.semantic.field import Field
from gravitino.api.semantic.metric import Metric
from gravitino.api.semantic.relationship import Relationship
from gravitino.api.semantic.semantic_model_change import SemanticModelChange
from gravitino.api.semantic.semantic_model_definition import SemanticModelDefinition
from gravitino.namespace import Namespace

client = GravitinoClient(uri="http://localhost:8090", metalake_name="example")
try:
    catalog = client.load_catalog("sales")
    models = catalog.as_semantic_model_catalog()
    ident = NameIdentifier.of("mart", "sales_model")

    # Run the Python operation examples here.
finally:
    client.close()
```

</TabItem>
</Tabs>

</details>

## Semantic Model Operations

### Create a Semantic Model

A model needs a name and a definition with at least one dataset. This example defines a revenue
metric over orders and links orders to customers by `customer_id`. The native REST API nests the
definition under `definition`. Its field names include `primaryKey` and `datatype`.

The relationship's `from` and `to` name datasets in the model. Its column lists and the datasets'
keys name fields declared in `fields` by the referenced datasets, not columns of the source
tables. Each array inside `uniqueKeys` defines one unique key.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "name": "sales_model",
  "comment": "Governed sales definitions",
  "properties": {"domain": "sales"},
  "definition": {
    "datasets": [
      {
        "name": "orders",
        "source": {"namespace": ["sales", "mart"], "name": "orders"},
        "primaryKey": ["order_id"],
        "fields": [
          {
            "name": "order_amount",
            "expression": {
              "dialects": [{"dialect": "ANSI_SQL", "expression": "order_amount"}]
            },
            "datatype": "Decimal"
          },
          {
            "name": "order_id",
            "expression": {
              "dialects": [{"dialect": "ANSI_SQL", "expression": "order_id"}]
            }
          },
          {
            "name": "customer_id",
            "expression": {
              "dialects": [{"dialect": "ANSI_SQL", "expression": "customer_id"}]
            }
          }
        ]
      },
      {
        "name": "customers",
        "source": {"namespace": ["sales", "mart"], "name": "customers"},
        "primaryKey": ["customer_id"],
        "uniqueKeys": [["customer_code"]],
        "fields": [
          {
            "name": "customer_id",
            "expression": {
              "dialects": [{"dialect": "ANSI_SQL", "expression": "customer_id"}]
            }
          },
          {
            "name": "customer_code",
            "expression": {
              "dialects": [{"dialect": "ANSI_SQL", "expression": "customer_code"}]
            }
          }
        ]
      }
    ],
    "relationships": [
      {
        "name": "orders_to_customers",
        "from": "orders",
        "to": "customers",
        "fromColumns": ["customer_id"],
        "toColumns": ["customer_id"]
      }
    ],
    "metrics": [
      {
        "name": "total_revenue",
        "expression": {
          "dialects": [{"dialect": "ANSI_SQL", "expression": "SUM(orders.order_amount)"}]
        },
        "datatype": "Decimal"
      }
    ]
  }
}' http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models
```

</TabItem>
<TabItem value="java" label="Java">

```java
Expression amountExpression = Expression.builder()
    .withDialects(new DialectExpression[] {
        DialectExpression.builder().withDialect(Dialects.ANSI_SQL)
            .withExpression("order_amount").build()
    }).build();
Field amount = Field.builder().withName("order_amount")
    .withExpression(amountExpression).withDatatype(DataType.DECIMAL).build();
// Key and join fields only need a name and an expression over the source columns.
Function<String, Expression> keyExpression = column ->
    Expression.builder()
        .withDialects(new DialectExpression[] {
            DialectExpression.builder().withDialect(Dialects.ANSI_SQL)
                .withExpression(column).build()
        }).build();
Field orderId = Field.builder().withName("order_id")
    .withExpression(keyExpression.apply("order_id")).build();
Field orderCustomer = Field.builder().withName("customer_id")
    .withExpression(keyExpression.apply("customer_id")).build();
Field customerId = Field.builder().withName("customer_id")
    .withExpression(keyExpression.apply("customer_id")).build();
Field customerCode = Field.builder().withName("customer_code")
    .withExpression(keyExpression.apply("customer_code")).build();
Dataset orders = Dataset.builder().withName("orders")
    .withSource(NameIdentifier.of("sales", "mart", "orders"))
    .withPrimaryKey(new String[] {"order_id"})
    .withFields(new Field[] {amount, orderId, orderCustomer})
    .build();
Dataset customers = Dataset.builder().withName("customers")
    .withSource(NameIdentifier.of("sales", "mart", "customers"))
    .withPrimaryKey(new String[] {"customer_id"})
    .withUniqueKeys(new String[][] {{"customer_code"}})
    .withFields(new Field[] {customerId, customerCode})
    .build();
Relationship ordersToCustomers = Relationship.builder().withName("orders_to_customers")
    .withFrom("orders").withTo("customers")
    .withFromColumns(new String[] {"customer_id"})
    .withToColumns(new String[] {"customer_id"}).build();

Expression revenueExpression = Expression.builder()
    .withDialects(new DialectExpression[] {
        DialectExpression.builder().withDialect(Dialects.ANSI_SQL)
            .withExpression("SUM(orders.order_amount)").build()
    }).build();
Metric revenue = Metric.builder().withName("total_revenue")
    .withExpression(revenueExpression).withDatatype(DataType.DECIMAL).build();
SemanticModelDefinition definition = SemanticModelDefinition.builder()
    .withDatasets(new Dataset[] {orders, customers})
    .withRelationships(new Relationship[] {ordersToCustomers})
    .withMetrics(new Metric[] {revenue}).build();

SemanticModel created = models.createSemanticModel(
    ident, "Governed sales definitions", definition, Map.of("domain", "sales"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
amount = Field(
    "order_amount",
    Expression([DialectExpression(Dialects.ANSI_SQL, "order_amount")]),
    datatype=DataType.DECIMAL)
def key_field(name):
    return Field(name, Expression([DialectExpression(Dialects.ANSI_SQL, name)]))
orders = Dataset(
    "orders",
    NameIdentifier.of("sales", "mart", "orders"),
    primary_key=["order_id"],
    fields=[amount, key_field("order_id"), key_field("customer_id")])
customers = Dataset(
    "customers",
    NameIdentifier.of("sales", "mart", "customers"),
    primary_key=["customer_id"],
    unique_keys=[["customer_code"]],
    fields=[key_field("customer_id"), key_field("customer_code")])
orders_to_customers = Relationship(
    "orders_to_customers",
    from_dataset="orders",
    to_dataset="customers",
    from_columns=["customer_id"],
    to_columns=["customer_id"])
revenue = Metric(
    "total_revenue",
    Expression([DialectExpression(Dialects.ANSI_SQL, "SUM(orders.order_amount)")]),
    datatype=DataType.DECIMAL)
definition = SemanticModelDefinition(
    datasets=[orders, customers],
    relationships=[orders_to_customers],
    metrics=[revenue])

created = models.create_semantic_model(
    ident, "Governed sales definitions", definition, {"domain": "sales"})
```

</TabItem>
</Tabs>

The REST response contains `code: 0` and a `semanticModel` object with `name`, `comment`,
`properties`, `definition`, and `audit`. The SDKs return a `SemanticModel` directly. Creating a name
that already exists reports a conflict without overwriting the model.

### List Semantic Models

Listing returns identifiers rather than complete definitions. With authorization enabled, it
includes only models visible to the caller.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models
```

</TabItem>
<TabItem value="java" label="Java">

```java
NameIdentifier[] identifiers = models.listSemanticModels(Namespace.of("mart"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
identifiers = models.list_semantic_models(Namespace.of("mart"))
```

</TabItem>
</Tabs>

REST identifiers include the namespace `["example", "sales", "mart"]`. SDK identifiers are relative
to the loaded catalog, such as `mart.sales_model`.

### Find Semantic Model Datasets by Source

A table or View can list its directly associated datasets across catalogs and schemas in the same
metalake. The caller needs access to the source metadata. Results include only datasets from models
the caller can load, with the same catalog and schema access requirements as loading those models.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/objects/table/sales.mart.orders/semantic-model-datasets
```

Use `view` instead of `table` for a View, and URL-encode the source's `catalog.schema.name` path
component when needed. Other source types are rejected.

</TabItem>
<TabItem value="java" label="Java">

```java
Table source = catalog.asTableCatalog().loadTable(NameIdentifier.of("mart", "orders"));
NameIdentifier[] datasets = source.supportsSemanticModels().listSemanticModelDatasets();
// A View returned by catalog.asViewCatalog().loadView(...) exposes the same capability.
```

</TabItem>
<TabItem value="python" label="Python">

```python
source = catalog.as_table_catalog().load_table(NameIdentifier.of("mart", "orders"))
datasets = source.supports_semantic_models().list_semantic_model_datasets()
# A View returned by catalog.as_view_catalog().load_view(...) exposes the same capability.
```

</TabItem>
</Tabs>

All three APIs return fully qualified identifiers, including the metalake and catalog. For example:

```json
{
  "code": 0,
  "identifiers": [
    {"namespace": ["example", "sales", "mart", "sales_model"], "name": "orders"}
  ]
}
```

* Each identifier's namespace is `[metalake, catalog, schema, semanticModel]`; `name` is the exact
  dataset alias in the model. Several datasets in one model can reference the same source and each
  appears separately. Preserve these components: a dataset name such as `orders.raw` is one name.
* Results are unique and sorted by namespace components, then dataset name, comparing each component
  case-sensitively by UTF-16 code units. Clients preserve that server order. An
  existing source with no visible matches returns an empty array. Missing sources and failed
  queries return errors.
* To list models only, derive model identifiers from the dataset namespaces and remove duplicates.
  In Java, use `NameIdentifier.of(dataset.namespace().levels())`; in Python, use
  `NameIdentifier.of(*dataset.namespace().levels())`. Select each result's catalog before loading
  its model through the catalog-scoped API.

Associations are stored atomically with a model definition. Creating or importing a model, and
explicitly replacing its definition, binds each dataset to the registered source ID resolved during
source validation. A replacement refreshes the binding even if the definition text is unchanged.
Model rename, comment, and property updates preserve existing bindings.

The lookup has these limits:

* **Source names can drift.** Renaming a source while preserving its registered ID retains the
  association, but does not rewrite `Dataset.source`. Inspect and explicitly replace affected model
  definitions when repairing references; a match does not prove that a model can execute.
* **Source name reuse does not transfer associations.** Dropping and recreating a source gives it a
  different ID. The new source has no inherited matches. Explicitly replace a model's definition
  to validate and bind it to the new source, if that is the intended reference.
* **Only current direct associations are indexed.** View dependencies are not followed, and old
  model snapshots do not retain historical associations. Models written before this feature have
  no indexed bindings until an authorized definition replacement; there is no automatic backfill.
* **Source addressing uses the existing object API format.** Literal dots in source namespace
  components have the same ambiguity as other metadata-object relationship routes. Dataset names
  in the response do not have that restriction.

For MCP usage, see the
[`list_semantic_model_datasets` tool](./gravitino-mcp-server.md#semantic-models).

### Check Sources of a Published Model

After a source table or view is renamed, dropped, or recreated, check whether the datasets of the
published revision still refer to the objects they were saved with:

```bash
curl -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/catalogs/analytics/schemas/semantic/semantic-models/sales/source-check
```

```json
{
  "code": 0,
  "revision": 3,
  "datasets": [
    {"name": "orders", "status": "MISSING",
     "currentSource": {"namespace": ["sales", "mart"], "name": "orders_v2"}},
    {"name": "customers", "status": "MATCH"}
  ]
}
```

The request needs permission to load the model. It never changes the definition or its bindings, and
it does not check columns or SQL expressions. Each dataset has one of these statuses:

| Status     | Meaning                                                              |
|------------|----------------------------------------------------------------------|
| `MATCH`    | The object under the source name carries the saved identifier.       |
| `MISSING`  | Nothing exists under the source name.                                |
| `REPLACED` | The source name now refers to a different object.                    |
| `UNKNOWN`  | The identity cannot be verified. See the causes listed below.        |

A dataset is `UNKNOWN` when:

* you cannot load the source,
* the model was written before source bindings were saved, or
* the catalog object does not carry its Gravitino identifier. This is the case for objects created
  outside Gravitino and for catalogs that cannot store the identifier. Such an object can be
  replaced directly in the external system without Gravitino noticing, so a matching name is not
  proof.

A `MATCH` relies on the identifier stored with the catalog object. A statement that copies an
object's comment or properties, such as `CREATE TABLE ... LIKE` in some systems, can copy the
identifier too.

A dataset is also `UNKNOWN` when its source catalog is disabled, or when the object under that name
carries an identifier that conflicts with the one Gravitino stores.

`currentSource` is returned only when the saved object is found under another name and you can load
it there. Gravitino learns of a rename made through Gravitino; a rename made directly in the
external system is usually reported as `MISSING` without `currentSource`. Loading sources has the
same effect as loading a table or view, including importing one that Gravitino has not seen yet.

### Load a Semantic Model

Load returns the stored definition, properties, comment, and audit information.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/sales_model
```

</TabItem>
<TabItem value="java" label="Java">

```java
SemanticModel loaded = models.loadSemanticModel(ident);
```

</TabItem>
<TabItem value="python" label="Python">

```python
loaded = models.load_semantic_model(ident)
```

</TabItem>
</Tabs>

### Save glossary terms with a metric

Set `"glossaryTerms": ["Revenue", "Sales"]` on a metric in a native model definition.
Use `glossary_terms: [Revenue, Sales]` in an Ossie document. The Java builder accepts
`withGlossaryTerms(new String[] {"Revenue", "Sales"})` and Python accepts
`glossary_terms=["Revenue", "Sales"]`.

A draft stores the selected names. Reading or exporting that revision returns the saved
names even if the live bindings change. For example, changing a metric from `Sales` to
`Revenue` in a draft leaves the live `USED_BY` lookup on `Sales` until publication.
The server resolves the names in the model's metalake and checks permissions again at
publication. A missing term or a denied change rolls back the publication. Names are
matched without regard to case or extra whitespace. Each term may appear only once per
metric. When glossary publication requires approval, you can save a draft, but you cannot
activate a selection that changes live bindings.

Publishing a revision, including publishing on save, replaces the live bindings of each
metric with an explicit list. An empty list removes all bindings. Omitting the field
preserves existing bindings for a retained metric. The named metric binding endpoint
updates live bindings immediately without changing saved revisions. Publishing a later
explicit list replaces those edits. This also applies when a comment or property change
publishes a new revision that copies the previous definition.

Saved names are part of the model definition. Anyone who can read or export that revision
can see the names, even if they cannot read the corresponding glossary definitions.
Live binding lookups still filter terms by the caller's glossary permissions.

### Discover Metrics in a Schema

Use schema-level metric discovery to find metrics across the current definitions of Semantic
Models in one schema. You can list identifiers or retrieve complete metric definitions without
first listing and loading each model. These examples use the `total_revenue` metric in
`mart.sales_model` created above, before importing any other models.

#### List Metric Identifiers

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  'http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-model-metrics'
```

The default is `details=false`; only `true` (case-insensitive) enables complete metric definitions.
If `sales_model` is the only model with metrics in this schema, the default response is:

```json
{
  "code": 0,
  "identifiers": [
    {
      "namespace": ["example", "sales", "mart", "sales_model"],
      "name": "total_revenue"
    }
  ]
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
NameIdentifier[] metricIdentifiers = models.listMetrics(Namespace.of("mart"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
metric_identifiers = models.list_metrics(Namespace.of("mart"))
```

</TabItem>
</Tabs>

Metric names are unique within a model. Two models can both define `total_revenue`; use the
namespace together with the metric name to distinguish them.

| Interface                                       | Namespace in each result                      | Metric name     |
| ----------------------------------------------- | --------------------------------------------- | --------------- |
| REST                                            | `["example", "sales", "mart", "sales_model"]` | `total_revenue` |
| Java / Python, using the loaded `sales` catalog | `["mart", "sales_model"]`                     | `total_revenue` |

The SDK methods accept a schema namespace, such as `Namespace.of("mart")`. Do not include the
metalake, catalog, or model in that argument.

#### Retrieve Metric Definitions

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  'http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-model-metrics?details=true'
```

For the same model, the response is:

```json
{
  "code": 0,
  "metrics": [
    {
      "namespace": ["example", "sales", "mart", "sales_model"],
      "metric": {
        "name": "total_revenue",
        "expression": {
          "dialects": [
            {"dialect": "ANSI_SQL", "expression": "SUM(orders.order_amount)"}
          ]
        },
        "datatype": "Decimal"
      }
    }
  ]
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
SemanticModelMetric[] metricInfos = models.listMetricInfos(Namespace.of("mart"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
metric_infos = models.list_metric_infos(Namespace.of("mart"))
```

</TabItem>
</Tabs>

Each SDK result exposes `namespace()` and `metric()`. The metric contains its name, expression,
and any stored data type, description, AI context, or custom extensions. To construct its identifier,
use `NameIdentifier.of(info.namespace(), info.metric().name())` in Java or
`NameIdentifier.builder(info.namespace(), info.metric().name())` in Python.

#### Ordering, Visibility, and Updates

Both listing modes sort results by the containing model's identifier and then by case-sensitive
metric name. Models without metrics contribute no entries. If there are no visible metrics, REST
returns an empty `identifiers` or `metrics` array and the SDKs return an empty array or list.

With authorization enabled, discovery requires access to the parent catalog and schema. It
includes metrics only from models the caller can discover through `USE_SEMANTIC_MODEL`,
`MODIFY_SEMANTIC_MODEL`, or ownership, as described in
[Ownership and Privileges](#ownership-and-privileges). Discovery does not revalidate access to
source tables or views and does not grant access to source data.

Discovery reflects each model's active revision: renaming a model changes the
namespace returned for its metrics, publishing a definition changes the discovered metrics,
and dropping it removes its metrics from discovery. Manage metric definitions through their
containing Semantic Models; discovery does not provide a separate metric lifecycle or execute
metric expressions.

An empty result is a successful discovery response. Missing schemas, denied parent access, and
unsupported operations are reported as errors. Storage or decoding failures fail the request
instead of returning partial results. See the
[REST API reference](./api/rest/gravitino-rest-api)
for response and error details.

### Alter a Semantic Model

Changes apply in order to the latest saved revision. A rename must be sent on its own, updates the
model name immediately, and creates no revision. A rename with `newSchemaName` also moves the model
to another schema in the same catalog. Like any rename, the move takes effect immediately and
creates no revision: revisions, publication state, metrics, ontology mappings, ownership, and
directly attached tags and policies stay with the model, and the publication policy is not
consulted. Whatever is resolved by location follows the model to its new schema, including
inherited tags and policies and who can see draft revisions. The target schema must exist and must
not already contain a model with the new name. In Java, use
`SemanticModelChange.rename(newName, newSchemaName)`; in Python, use
`SemanticModelChange.rename(new_name, new_schema_name)`. Comment, property, and
definition changes save a new revision.

:::note
Moving a model to another schema requires a Gravitino server that supports it. Older servers ignore
`newSchemaName` and only rename the model.
:::

| Change                                     | REST update                                                                                    |
| ------------------------------------------ | ---------------------------------------------------------------------------------------------- |
| Rename within the schema                   | `{"@type":"rename","newName":"renamed_model"}`                                                 |
| Move to another schema in the same catalog | `{"@type":"rename","newName":"renamed_model","newSchemaName":"curated"}`                       |
| Update or clear the comment                | `{"@type":"updateComment","newComment":"Reviewed sales definitions"}`; use `null` to clear it. |
| Set a property                             | `{"@type":"setProperty","property":"domain","value":"finance"}`                                |
| Remove a property                          | `{"@type":"removeProperty","property":"domain"}`                                               |
| Replace the definition                     | Set `@type` to `replaceDefinition` and supply the complete native definition in `definition`.  |

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X PUT -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "updates": [
    {"@type": "updateComment", "newComment": "Reviewed sales definitions"},
    {"@type": "setProperty", "property": "domain", "value": "finance"}
  ]
}' http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/sales_model
```

</TabItem>
<TabItem value="java" label="Java">

```java
SemanticModel altered = models.alterSemanticModel(
    ident,
    SemanticModelChange.updateComment("Reviewed sales definitions"),
    SemanticModelChange.setProperty("domain", "finance"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
altered = models.alter_semantic_model(
    ident,
    SemanticModelChange.update_comment("Reviewed sales definitions"),
    SemanticModelChange.set_property("domain", "finance"))
```

</TabItem>
</Tabs>

A definition replacement includes the complete definition and revalidates its sources. Load
`latest` to prepare an edit, then send its revision as `expectedRevision`. Java passes this number
before the change arguments, and Python uses the keyword `expected_revision`. On HTTP 409
(`OptimisticLockException`), reload latest and reapply the edit. You can also supply this
precondition for a comment, property, or rename request.

### Read and Export Revision History

A regular load or Ossie export uses the active revision. By default every save publishes
immediately. A deployment with a deferred publication policy saves drafts and keeps the previous
published revision active. With authorization enabled, only callers with modify access—or callers
permitted by a `SemanticModelDraftVisibilityPolicy` registered via `ServiceLoader`—can see drafts
in the revision history, tag listings, Domain listings, and single-object governance endpoints
(owner, tags, and policies). If `latest` is a draft, `GET /revisions/latest` returns HTTP 404 to a
read-only caller. The regular model URL returns the active revision when one exists.
Each model keeps its newest 100 revisions by default. The server setting
`gravitino.entity.store.semanticModel.versionRetentionCount` accepts 1 through 1000.
The active revision is always retained. Explicitly published revisions stay readable for the
lifetime of the model.

Relative to the Semantic Model URL, use `GET /revisions` to list summaries newest first,
`GET /revisions/latest` to load the newest save, and `GET /revisions/7` to load revision 7.
Append `/ossie?format=json` to export a selected revision as JSON. The response metadata
includes `revision` and `status`, and published revisions report `publishedBy` and `publishedAt`.
History also returns the writer's audit information. Use a previously retained definition in a
conditional alter to restore it as a new revision.

```java
SemanticModel latest = models.loadSemanticModel(ident, SemanticModelCatalog.LATEST_REVISION);
SemanticModelRevision[] history = models.listSemanticModelRevisions(ident);
OssieDocument old = models.exportOssieDocument(ident, 1, OssieFormat.YAML);
models.alterSemanticModel(
    ident, latest.revision(), SemanticModelChange.replaceDefinition(definition));
```

```python
latest = models.load_semantic_model(ident, revision="latest")
history = models.list_semantic_model_revisions(ident)
old = models.export_ossie_document(ident, revision=1)
models.alter_semantic_model(
    ident,
    SemanticModelChange.replace_definition(definition),
    expected_revision=latest.revision(),
)
```

## Apache Ossie Import and Export

An Ossie document uses snake_case names, string source identifiers, and root-level datasets,
relationships, and metrics. See [Exchanging Definitions](./semantic-models.md#exchanging-definitions)
for the mapping from the native REST format.

### Import a Document

Save the following as `sales.ossie.yaml`. It uses a different model name so it can be imported
alongside the model created above:

```yaml
version: 0.2.0.dev0
name: imported_sales_model
description: Imported sales definitions
datasets:
  - name: orders
    source: sales.mart.orders
    primary_key: [order_id]
    fields:
      - name: order_amount
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: order_amount
        datatype: Decimal
      - name: order_id
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: order_id
      - name: customer_id
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: customer_id
  - name: customers
    source: sales.mart.customers
    primary_key: [customer_id]
    unique_keys: [[customer_code]]
    fields:
      - name: customer_id
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: customer_id
      - name: customer_code
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: customer_code
relationships:
  - name: orders_to_customers
    from: orders
    to: customers
    from_columns: [customer_id]
    to_columns: [customer_id]
metrics:
  - name: total_revenue
    expression:
      dialects:
        - dialect: ANSI_SQL
          expression: SUM(orders.order_amount)
    datatype: Decimal
custom_extensions:
  - vendor_name: GRAVITINO_PROPERTIES
    data: '{"domain":"sales"}'
```

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/yaml" --data-binary @sales.ossie.yaml \
  http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/ossie
```

</TabItem>
<TabItem value="java" label="Java">

```java
SemanticModel importedModel = models.importOssieDocument(
    Namespace.of("mart"), OssieDocument.yaml(Files.readString(Path.of("sales.ossie.yaml"))));
```

</TabItem>
<TabItem value="python" label="Python">

```python
imported_model = models.import_ossie_document(
    Namespace.of("mart"), Path("sales.ossie.yaml").read_text(encoding="utf-8"))
```

</TabItem>
</Tabs>

Import creates a new model using the name in the document and applies the same validation as
native creation. An existing name reports a conflict. REST returns the native `semanticModel`
response; the SDKs return a `SemanticModel`.

Send the raw document text. For JSON, use `Content-Type: application/json` in REST,
`OssieDocument.json(...)` in Java, or `document_format="json"` in Python. YAML requests use
`application/yaml`; `application/x-yaml` and `text/yaml` are also accepted. An omitted content type
defaults to YAML, while an unsupported content type returns `415`. Use an explicit content type
with curl, since its data options otherwise send a form content type.

### Export a Document

Export the native model as an Ossie JSON document:

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl 'http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/sales_model/ossie?format=json' \
  -o exported-sales.ossie.json
```

</TabItem>
<TabItem value="java" label="Java">

```java
OssieDocument exported = models.exportOssieDocument(ident, OssieFormat.JSON);
Files.writeString(Path.of("exported-sales.ossie.json"), exported.content());
```

</TabItem>
<TabItem value="python" label="Python">

```python
exported = models.export_ossie_document(ident, document_format="json")
Path("exported-sales.ossie.json").write_text(exported, encoding="utf-8")
```

</TabItem>
</Tabs>

For YAML, use `format=yaml` in REST, `OssieFormat.YAML` in Java, or `document_format="yaml"` in
Python. REST and Python default to YAML when the format is omitted. REST returns the document
text without the native response wrapper, and Python returns that text unchanged.

The `ossie-version` model property supplies the document's `version`. Native creation records the
server's default when the property is omitted; import records the document version. Other model
properties are exchanged through the root `GRAVITINO_PROPERTIES` custom extension, whose `data`
is a JSON object encoded as a string. Its values must be strings. Use `properties` when creating a
model through the native API; the reserved extension is for Ossie exchange.

## Ownership and Privileges

When authorization is enabled, a model's creator becomes its owner. For callers using explicit
privilege grants, access also requires `USE_CATALOG` and `USE_SCHEMA` on the parent objects:

| Operation                 | Required model privilege or ownership                                                                   |
| ------------------------- | ------------------------------------------------------------------------------------------------------- |
| Create or import          | `CREATE_SEMANTIC_MODEL` on the containing schema or an ancestor.                                        |
| Discover, load, or export | `USE_SEMANTIC_MODEL`, `MODIFY_SEMANTIC_MODEL`, or ownership.                                            |
| Alter or rename           | `MODIFY_SEMANTIC_MODEL` or ownership.                                                                   |
| Move to another schema    | `MODIFY_SEMANTIC_MODEL` or ownership, plus `CREATE_SEMANTIC_MODEL` on the target schema or an ancestor. |
| Drop                      | Ownership; `MODIFY_SEMANTIC_MODEL` alone is insufficient.                                               |

Parent owners can also operate on contained models under the
[access-control rules](./security/access-control.md#required-privileges). A schema owner still
needs access to the catalog. Create, import, and definition replacement additionally check the
caller's access to every source table or view. Permission to load a Semantic Model does not itself
grant permission to read its source data.

To create or import a model with nonempty metric term lists, you also need model access
before ownership is assigned. The same binding rules apply as for an existing metric.
You can administer the model and bind visible approved terms, or read the model and edit
the terms. If you only have creation privileges, omit the lists or use empty lists, then
add terms after creation.

Ownership and role grants use metadata object type `SEMANTIC_MODEL` and a name such as
`sales.mart.sales_model` within the selected metalake. See
[Ownership](./security/access-control.md#ownership) and the
[access-control walkthrough](./security/access-control.md#walkthrough) to manage owners and roles.
Setting a string property named `owner` does not transfer ownership.

### Tags and Policies

Create a tag in the metalake before attaching it to a Semantic Model. For an existing tag named
`certified`, use the `semantic_model` object type in the REST path:

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{"tagsToAdd": ["certified"]}' \
  http://localhost:8090/api/metalakes/example/objects/semantic_model/sales.mart.sales_model/tags
```

Tag operations have their own authorization requirements. See
[Manage Tags](./manage-tags-in-gravitino.md#object-operations) for creating, attaching, listing, and
removing tags. Policies are selected through tags; see
[Policy-to-Tag Associations](./manage-policies-in-gravitino.md#policy-to-tag-associations).

## Drop a Semantic Model

Drop the models after trying the examples. Dropping removes the semantic metadata and its
governance associations without deleting source tables, views, or data.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X DELETE -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/sales_model
curl -X DELETE -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/example/catalogs/sales/schemas/mart/semantic-models/imported_sales_model
```

</TabItem>
<TabItem value="java" label="Java">

```java
boolean dropped = models.dropSemanticModel(ident);
boolean importedDropped = models.dropSemanticModel(
    NameIdentifier.of("mart", "imported_sales_model"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
dropped = models.drop_semantic_model(ident)
imported_dropped = models.drop_semantic_model(
    NameIdentifier.of("mart", "imported_sales_model"))
```

</TabItem>
</Tabs>

REST returns `{"code":0,"dropped":true}` when the model is dropped, while the SDKs return a boolean.
An authorized request for an absent model returns `false` (`dropped: false` in REST).

## Other Interfaces

The [Gravitino MCP server](./gravitino-mcp-server.md#semantic-models) provides
`list_of_semantic_models`, `load_semantic_model`, `create_semantic_model`, `alter_semantic_model`,
`drop_semantic_model`, `list_metrics`, `list_metric_infos`, `list_semantic_model_datasets`,
and `list_semantic_model_revisions`.
Enable the `semantic_model` tool tag when filtering tools. Metric discovery tools return the same
full namespaces as REST.
Create and alter use the native REST definition format. Use REST or the SDKs for Ossie import and
export.
