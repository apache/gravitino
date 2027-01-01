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

# Semantic Model and Ossie 0.3 Evolution

## Status and scope

This proposal supplements the [Semantic Model design](gravitino-semantic-model-design.md) and
addresses [#15473](https://github.com/apache/gravitino/issues/15473). It describes metadata behavior;
it does not implement the APIs or claim expression execution support.

**Implementation is on hold, including P1, until Ossie 0.3.0-incubating is formally released.**
After the release, pin its artifacts and re-review the whole design, including upgrade and rollout,
before agreeing to implementation. Specification finalization alone does not lift this hold.

The objective is governed, reusable SQL-defined business metrics whose scope and expressions survive
the native lifecycle and JSON/YAML interchange. Aligning with Ossie serves that objective.

The implementation baseline examined is Apache Gravitino
[`d44140c38146abaf960d851ae66d265f216aa601`](https://github.com/apache/gravitino/tree/d44140c38146abaf960d851ae66d265f216aa601).
This is a development commit, not the final 2.0.0 release contract. Before implementation, review
intervening changes and add tests using actual 2.0.0 artifacts and persisted fixtures when available.

## 1. Business requirements

### Reusable SQL metrics

Revenue and order count should be defined once and reused by average order value and other business
calculations. Copying formulas between BI tools and AI consumers creates inconsistent results and
fragmented governance. The following example illustrates the reviewed pre-release snapshot, not
the final export contract.
Regenerate its version and expression/source members against the selected release before shipping:

```yaml
version: 0.3.0.dev0
name: orders_model
datasets:
  - name: orders
    source:
      kind: table
      identifier: [sales, public, orders]
    fields:
      - name: amount
        display_name: Order amount
        extended_metadata:
          default_aggregation: sum
          hidden: false
        expression:
          sql: amount
      - name: dt
        expression:
          sql: dt
    metrics:
      - name: revenue
        display_name: Revenue
        extended_metadata:
          desired_direction: higher_is_better
          group_labels: [Sales, Finance]
        expression:
          sql: SUM(amount) FILTER (WHERE dt = '2026-11-26')
      - name: order_count
        expression:
          sql: COUNT(*) FILTER (WHERE dt = '2026-11-26')
metrics:
  - name: average_order_value
    expression:
      sql: AGG(orders.revenue) / AGG(orders.order_count)
```

A consumer must evaluate composition in the consuming query's aggregation context. It must not
replace AGG with SUM or sum already calculated ratios. This example does not define a zero-denominator
policy; authors and consumers must apply the expression language's supported behavior explicitly.

### Full-snapshot partitions

Each daily partition may contain a complete historical snapshot. Aggregating several partitions
without a restriction can repeatedly count the same business records. Intrinsic predicates make the
selected snapshot part of both foundational metric definitions instead of an external reminder.

This does not select the latest successful snapshot automatically. A literal date is fixed;
"yesterday" need not be complete. Dataset-wide restrictions or dynamic selection still need a
governed source view, an agreed consumer policy, or future Ossie work. AI context remains advisory.

### Goals and non-goals

Support dataset metrics, portable sql, standard composition, schema-level discovery, preservation
through revisions, and faithful JSON/YAML interchange. Integrate with existing Java/Python clients,
MCP, and UI rather than creating parallel semantic-model services.

Query planning, execution, materialization, Ontology, independent metric privileges, and arbitrary
recursive metric references are excluded. Planning remains related work under
[#14308](https://github.com/apache/gravitino/issues/14308). Exact YAML formatting/comment preservation
is not a goal; semantic preservation is.

## 2. Specification baseline and supported profile

### Release baseline and stabilization boundary

Target the **0.3.0-incubating release**, rather than the previous development SHA. Record the exact
release tag, immutable commit, schema version string, and fixtures together when it exists. The
release artifact name and the version declared inside the specification are not assumed identical.
As of this revision no release is available to pin; do not invent its tag or SHA.

The December 28 review uses Ossie
[`edc3a0ce`](https://github.com/apache/ossie/tree/edc3a0ce7f2320af3d0364fc95d8895374cbfc17)
(`0.3.0.dev0`) for the example and proposed mappings below. The original audit used
`4366ddaeb96f95908c19254aef1eaa9a73ebdc46`. Neither snapshot authorizes imports under a
development version. The proposed mappings reflect the merged expression changes
([#817](https://github.com/apache/ossie/pull/817), [#868](https://github.com/apache/ossie/pull/868)),
metric scoping ([#778](https://github.com/apache/ossie/pull/778)) and relationship cardinality
([#794](https://github.com/apache/ossie/pull/794)). Compare the entire schema and its semantic
rules with the release before starting P1. Review release notes and test each later patch before
changing the pin.

Before enabling the feature, replace the development schema inventory with one generated from the
release, record every intentional profile restriction, validate all fixtures, and identify the first
supporting Gravitino release. A changed development snapshot must not silently become a new baseline.
Legacy support continues to use the actual supported Gravitino fixtures and the historical Ossie
0.2 baseline at `88e0011148283302c9a04cd0287e00e0b9d87354`.

### Complete coverage within existing design boundaries

Cover every member and variant of the selected release core schema in JSON and YAML **except explicitly
documented intentional restrictions of the existing Gravitino design**. The table summarizes the reviewed
development schema. Coverage means each schema
member/variant has a supported mapping or an explicit, tested restriction, not that upgrading Ossie
requires removing unrelated design boundaries. No additional restrictions may be hidden as omissions.

| Object | Members and variants | Mapping or restriction |
|---|---|---|
| Document | version, name, description, ai_context, datasets, relationships, metrics, nonportable_extensions | Existing flat single-model converter; version registry, model name/comment, complete definition |
| Dataset | name, source, primary_key, unique_keys, description, ai_context, fields, metrics, nonportable_extensions | Add metrics; retain existing relation-source binding and key rules |
| Field | name, expression, dimension, label, display_name, description, datatype, ai_context, extended_metadata, nonportable_extensions | Full existing mapping plus sql; dimension.is_time omitted/true/false and empty dimension fixtures |
| Metric in either scope | name, expression, display_name, description, datatype, ai_context, extended_metadata, nonportable_extensions | Same Metric value; preserve placement, no flattening |
| Relationship | name, from, to, from_columns, to_columns, cardinality, ai_context, nonportable_extensions | Preserve key order, references and explicit cardinality |
| Source | String or object with kind: table and identifier | Resolve supported relation identifiers as described below |
| FieldExtendedMetadata | default_aggregation, default_time_granularity, hidden, group_labels | Typed optional field metadata |
| MetricExtendedMetadata | desired_direction, hidden, group_labels | Typed optional metadata in both scopes |
| Expression | sql only, dialect variants only, both; dialect/expression per entry | Native dialects remains compatible; portable nonportable_dialects mapping is release-dependent; preserve both as-is, with no precedence |
| AIContext | String or object with instructions, synonyms, examples, arbitrary additional properties | Preserve deep JSON values and exact numbers on all supported objects |
| Extensions | vendor_name plus object data | Adapt to existing CustomExtension JSON-text payload, section 6 |
| DataType | String, Integer, Decimal, Float, Boolean, Date, Time, DateTime, DateTimeTz, Opaque | Preserve every enum and omission; no invented types |
| Dialect/Vendor | Arbitrary nonempty strings | Preserve exact values; schema examples are not enums |
| Optional members | Absent/empty collections where valid, omitted nullable native fields, Unicode names | Do not emit unsupported JSON null or alter ordering/identity |

### Catalog-backed sources

Keep the native NameIdentifier and existing catalog resolution and authorization checks. The
reviewed schema permits a string (including a query) or a structured table or view reference.
Gravitino supports only resolvable relation identifiers. A query, unknown kind, unresolved name
or unrepresentable path fails at the source path. Do not store raw queries or guess missing levels.

- Parse strings with the existing quoted-identifier grammar. Preserve escaped quotes and literal
  dots within quoted parts.
- For `kind: table`, pass the ordered, nonempty `identifier` parts directly to NameIdentifier.
  The final part names the relation. Ossie assigns no fixed catalog or schema meaning to earlier
  parts. Apply Gravitino's existing namespace rules and reject unsupported depths explicitly.
  For example, `[sales, public, "orders.v1"]` has three parts. Joining and splitting on dots
  would incorrectly turn it into four.
- Propose canonical structured table output for 0.3 regardless of input spelling. Preserve the
  identifier parts across reimport. Legacy exports keep their existing escaped string format.
  Neither the input spelling nor the choice of string versus object needs a storage column.

Retain existing catalog-backed source authorization, key/reference validation, naming rules, and
native-versus-portable model separation. Record each restriction with its rationale and negative
fixture. New sql/dataset metrics within this profile must not be rejected merely because the old
DTOs cannot represent them. Preserve the distinction between valid format and valid model-local
references. Metadata preservation is not SQL or engine semantic verification.

The reviewed development schemas accept arbitrary nonempty vendor and dialect strings; recheck
this when pinning the release, do not retain the legacy
Dialect enum as a modern restriction. The legacy converter must diagnose custom values it cannot
export under its own target instead of renaming them.

Maintain a fixture manifest enumerating root/$defs members and variants. Each entry links JSON/YAML,
DTO, storage, and consumer tests, or the documented restriction test. Schema updates fail coverage
checks until the manifest is reviewed. Do not claim support for future snapshots or optional external
vendor specifications based on this core-schema profile.

### Relationship cardinality

Add optional `cardinality` to Relationship. For `ManyToOne`, each row in `from` matches at most
one row in `to`. For `OneToMany`, each row in `to` matches at most one row in `from`.
`OneToOne` imposes both limits. Reject unsupported values such as `ManyToMany` at the relationship member path.
The effective default is `ManyToOne`. Preserve absence on historical reads and export, and preserve
an explicitly supplied `ManyToOne` through storage and export. Never swap endpoints or key arrays
to encode direction. Consumers handle join fanout and query planning.

Exercise every value, omission and invalid input in JSON/YAML. Include orders as `from` and order
lines as `to` with `OneToMany`. Verify the direction and composite field order after revision
reads, publication and export.

## 3. Native values and validation

Add optional Metric[] metrics to Dataset and optional String sql to Expression, with Java builders,
Python values, DTOs, defensive copying, equality, and serialization. Preserve existing constructors,
getters, and absent/empty distinctions where applicable. Reuse Metric for both scopes.

### Display names and extended metadata

Add optional `displayName` and `extendedMetadata` to Field and Metric in both SDKs and DTOs.
Map them to `display_name` and `extended_metadata` on interchange. References, collision checks,
sorting and edit targets continue to use `name`. A field's `label` remains an independent category.
Use two immutable values with optional members and defensive copies of lists.

| Native value | Portable members | Allowed values in the reviewed snapshot |
|---|---|---|
| Both | hidden, group_labels | Boolean and ordered array of strings, respectively |
| FieldExtendedMetadata | default_aggregation | sum, avg, min, max, count, count_distinct, median, stddev, variance, none |
| FieldExtendedMetadata | default_time_granularity | day, week, month, quarter, year, auto |
| MetricExtendedMetadata | desired_direction | higher_is_better, lower_is_better, neutral |

Keep these standard properties separate from vendor extensions. Reject unknown enum values and
misplaced members such as a field's `desired_direction`. Preserve omission, an empty metadata
object, explicit false and empty lists distinctly. These hints never change query results or grant
access. A hidden member remains referenceable and must survive discovery and complete edits.

### Expressions and scope

The proposed native expression contains nonblank sql, nonempty dialects, or both. The native
dialects member remains backward compatible; its portable document spelling is determined by the
release schema (already renamed to nonportable_dialects on the development line). Preserve both
representations as-is, with no precedence rule. Under the #868 direction described in review,
top-level sql is the only portable representation; entries in nonportable_dialects remain opaque,
including an entry named OSSIE_SQL_2026. Do not interpret that name as portable SQL, compare the
representations for equivalence, or rewrite/discard either when both are present. Recheck these
semantics against the formal release before implementing the native mapping.

Dataset fields and metrics share a local namespace; enforce collisions under reviewed name rules.
Model metrics and different datasets may have same-named metrics because scope disambiguates them.
Dataset metric expressions use local fields or source.column; model expressions use dataset.field and may
use AGG(dataset.metric). Preserve the pinned AGG(source.measure) representation within supported
sources without claiming Gravitino knows which columns are measures.

Separate field expressions over source columns from dataset **metric** expressions. In a dataset
metric a bare name must resolve to a declared field. The qualifier `source` is case insensitive.
A field named `source` shadows it, so that dataset's metrics cannot address source columns.
Model metrics cannot access source columns. Each AGG takes one reference of the appropriate
kind and cannot carry FILTER. Rejecting AGG of a field, a bare metric reference or a source
measure in a field expression requires semantic resolution. Keep these cases in parser/planner
tests, separate from metadata round trips. Keys and relationship column arrays refer to declared
fields, even when their underlying source column names differ.

Keep validation layers explicit:

- Structural/model-local: required members, duplicates, scope metadata, expression representation,
  keys, relationships, AI context, and JSON-object extension conversion.
- Catalog-dependent: existing source binding/access checks run as the author.
- Parser/planner-dependent: portable SQL syntax/reference forms, type semantics, measure relations,
  effective data authorization, compilation, and execution. Do not use regex for SQL references.

Parser-backed checks may be added with explicit coverage; without them, do not claim complete SQL
semantic validation. Opaque vendor SQL remains opaque. A requested strict validation level cannot
silently report success for checks not performed.

Existing persisted expressions remain readable. Do not automatically reinterpret an old dialect as
new portable sql: reserved AGG/METRIC semantics can differ. Explicit conversion must diagnose semantic
incompatibility or retain an appropriate vendor representation.

## 4. Client compatibility and safe replacement

### Existing behavior and evidence

SemanticModelUpdatesRequest already requires expectedRevision for complete definition replacement.
It protects freshness, not understanding: a client can read the current revision, lose unknown members,
and replace that same revision.

Experiments against the audited old Python DTOs showed that dataset metrics disappear; sql-only
expressions serialize to an empty object and fail native conversion; sql with dialects silently loses
sql. Java client mapping ignores unknown members in source. UI utility experiments rejected model
sql-only expressions, did not validate dataset metrics, but preserved untouched members during a
metadata-only edit. These are focused experiments, not released-2.0.0 integration tests.

For the opposite direction, GravitinoClientBase.checkVersion runs by default. The implementation
compares major/minor, ignores patch, and permits configuration that disables the check. A newer minor
Java client is therefore blocked from an older server by default, but this is not universal feature
negotiation for raw HTTP, all languages, disabled checks, or patch-level additions.

A local probe using the actual server ObjectMapper with the existing DatasetDTO and ExpressionDTO
confirmed FAIL_ON_UNKNOWN_PROPERTIES=true: metrics and sql respectively raise
UnrecognizedPropertyException. This verifies mapper/DTO behavior, not an end-to-end HTTP response or
final released artifact. Add a REST regression with the frozen old request shapes to prove rejection
before persistence.

### New client to old server: reuse existing mechanisms

Do not add a capabilities endpoint. Use existing server version metadata and client checks. Document
the first supporting release before enabling the feature; if support is introduced at patch level,
a feature-specific minimum-version check must compare that level rather than assuming checkVersion
covers it. Python, UI, and MCP use the existing version information where they need feature gating.
An unknown/development version is not affirmative support for modern authoring.

Old servers should reject new members through strict nested DTO mapping; preserve this behavior and
verify it in the client/server matrix. A modern model-version export must not be silently assumed supported: use it only on a server
version that implements the corresponding adapter. Raw applications that disable client
checks remain responsible for version handling; server validation still rejects unsupported payloads.
Do not weaken unknown-member rejection to accept the upgrade.

### Existing client version for projection and replacement protection

Reuse `X-Client-Version` and `Utils.getClientVersion`, as existing Fileset endpoints do. Java and
Python clients already send this header. Let T be the first Gravitino release supporting this feature;
record T before implementation enablement, with a version comparison that includes the relevant
release components. Requests below T are legacy clients; T or newer use the complete representation.

Follow the existing missing/blank-header behavior: assume the current server version, not a legacy
client. Preserve existing malformed-version/error handling and test it. This is compatibility
selection, not authenticated capability negotiation. Raw callers that omit or spoof the version are
responsible for the full-replacement payload they construct. Do not add a second contract header,
capabilities endpoint, opt-in contract parameter, or persisted compatibility marker.

The conceptual requiredContract rule uses member presence in the full native definition. It
requires a writer at least T for complete replacement if any of these members is present:

- Dataset metrics or expression sql.
- Field or metric displayName or extendedMetadata in either scope.
- Relationship cardinality, including an explicit ManyToOne.

An empty metrics array, empty metadata object or explicit hidden=false also requires T.
Check presence before applying defaults. An omitted cardinality alone never raises the minimum
version. A structured table source maps to the existing native identifier and adds no new member.
Existing customExtensions with JSON-text data alone do not require T, even after 0.3 import. An editable
ossie-version property does not bypass the content rule; section 8 separately checks version/content
consistency.

| Operation | Client version below T | Client version T or newer (including missing header under existing defaults) |
|---|---|---|
| Load legacy definition/revision | Existing complete representation | Same definition, no implicit migration |
| Load definition with new members | Legacy response projection below | Complete definition |
| Model/revision metadata listing | Existing behavior | Existing/additive metadata |
| Create/replace legacy definition | Existing validation and expectedRevision for replacement | Same behavior |
| Create definition containing new native members | Reject rather than accept data the legacy contract cannot retain | Allow after feature enablement and model-version validation |
| Replace current definition requiring T | Reject even if incoming request omits them and expectedRevision matches | Allow with expectedRevision and normal validation |
| Rename/comment/unrelated property changes | Preserve complete definition on server | Same |
| Publish retained revision | Existing authorization and publication rules; no replacement guard | Same |

Publication submits no definition and therefore cannot lose members through a reconstructed payload.
It needs no client-version replacement guard. Global deployment/feature-enable checks still prevent
activating unsupported data on an incompatible server fleet. A change to ossie-version is not an
unrelated property update: validate it against the complete candidate definition as described in
section 8, regardless of client version.

### Legacy read projection

Construct a response copy; never mutate or save the stored snapshot. For older clients:

1. Remove dataset metrics from each dataset response.
2. At every returned field/model-metric expression containing sql, remove the sql member and insert
   an OSSIE_SQL_2026 dialect entry containing exactly its text. If that dialect already exists,
   replace its expression in this response copy rather than append a duplicate. This is a lossy
   legacy response encoding of top-level sql, not a precedence rule between the stored representations.
   The original opaque entry remains unchanged in storage and in complete modern responses.
   Preserve other dialect entries and order under a documented stable rule.
3. Omit displayName and extendedMetadata on fields and model metrics and omit relationship
   cardinality. This view cannot communicate join direction for OneToMany or uniqueness for
   OneToOne. Consumers that rely on cardinality must upgrade before using those models.
4. Keep the existing native dialects spelling, customExtensions, identity, revision, properties,
   publication metadata, and other supported members. Do not change the model's actual ossie-version
   property to pretend a stored migration occurred.

Use the same projection for historical loads and default detailed metric discovery. Dataset metrics
are unavailable to legacy consumers, consistent with the model-only discovery default. A model
metric referencing AGG(dataset.metric) can still reference a hidden dataset metric; the projection
is a readable legacy DTO representation, not a promise that an old consumer can resolve or evaluate
new composition semantics. Consumers needing those semantics must upgrade. Projection is not an
editable lossless round trip and is not a legacy Ossie export.

Explicit dataset-inclusive info discovery is a new operation intended for clients at least T. Reject
an explicit new-scope request carrying an older client version rather than misrepresent dataset
metrics as model-level identifiers. Legacy default discovery remains model-only and projects sql.

### Atomic writer guard and caller responsibility

Before complete replacement/import-with-replacement, load the full current definition, check
expectedRevision, and reject callers below T when the content-based requiredContract requires T.
Check the existing stored definition, not just the incoming legacy DTO that may already have lost
members. Validate the full proposed definition and resulting properties before persisting under the
existing transaction/version checks. An overlapping upgrade causes a revision failure; failed guards
create no visible new revision or identity changes. Check newly introduced members too when an old
caller tries to add them to a legacy model.

Cover native SDK/REST and import replacement paths. Internal/direct Java callers are current server
code and remain responsible for constructing complete definitions; do not add a parallel context
negotiation framework. SDKs must not silently strip new fields, but an application rebuilding a model
with a new SDK and old application logic owns its replacement intent, as with any full-replacement
API. Missing/current version is deliberately not treated as proof of preservation.

Use existing exception conventions with a stable incompatible-client replacement error (proposed
HTTP 409), distinct from stale revision and invalid model content. Reads no longer return 409 merely
because they need the legacy projection. Unknown request members remain strict validation errors.



## 5. Scoped metric discovery without new identities

### Logical scope versus internal IDs

A logical reference is `(model, optional dataset, metric name)`. Do not encode it by concatenating
names with dots or changing namespace length. The model and dataset scopes remain distinct.

Existing metric IDs are internal. Current schema discovery reads definitions from active snapshot JSON,
not identity-table rows. No current consumer requiring stable dataset-metric IDs was identified.
Therefore leave semantic_model_metric_meta, model-level identity reconciliation, and existing IDs
unchanged. Dataset metrics do not allocate internal identity rows in this proposal. Introduce scoped
identity persistence only when a concrete consumer, such as member tags or lineage, requires it.
No mixed-binary scoped-identity reconciliation mechanism is needed here.

### Extend existing info results

Keep `listMetrics(namespace): NameIdentifier[]` model-only, including sorting and namespace behavior.
Keep `listMetricInfos(namespace)` model-only by default. Add an explicit scope overload for the info
variant and an optional dataset filter, using the existing SemanticModelMetric return type:

```text
SemanticModelMetric.dataset(): @Nullable String, default null
listMetricInfos(namespace): SemanticModelMetric[]
listMetricInfos(namespace, scope, datasetFilter): SemanticModelMetric[]
scope = MODEL | DATASET | ALL
```

Use a default method returning null on the Java interface so existing implementors remain compatible.
Add an optional dataset member to SemanticModelMetricDTO, ImmutableSemanticModelMetric, and Python
info results. Omit it for model metrics; the containing namespace still ends at the model.

Example scoped response item using the existing metric-info shape:

```json
{
  "namespace": ["metalake", "catalog", "schema", "orders_model"],
  "dataset": "orders",
  "metric": {"name": "revenue", "expression": {"sql": "SUM(amount)"}}
}
```

On the existing REST resource, details=true with no scope retains model-only behavior; scope=MODEL,
DATASET, or ALL explicitly selects info discovery. Dataset filters require a dataset-inclusive scope.
Reject scope with identifier-only discovery rather than inventing NameIdentifier encodings. Dataset-inclusive scoped calls require a client version at least T. Preserve catalog-relative namespace normalization.

Read datasets and metrics from each selected active snapshot in the existing metric service/query
projection, then construct existing info objects. Do not require identity joins or perform a full load
per metric. Sort by model, fixed MODEL/DATASET scope order, dataset, then metric name. Enforce enclosing
model visibility. Missing/unreadable selected snapshots fail the request, not a partial successful list.
Results for one model use one committed snapshot; there is no new global snapshot promise.

Modern info results retain displayName and extendedMetadata, including hidden metrics. Apply
display preferences in presentation lists after authorization. Legacy info discovery applies
the same response projection as model loads, including metadata omission. It does not
reject a whole list merely because a model metric uses sql, and it never returns dataset metric info
through identifier-only/default model discovery. Stored definitions remain complete.

## 6. Single extension model and target-specific mapping

Retain CustomExtension, its String data() accessor, native customExtensions arrays, and existing
storage columns. No parallel NonportableExtension type, nonportableExtensions native array, or
extension database column is needed. An optional immutable structured accessor can be added without
changing the existing return type, but is not a prerequisite for the upgrade.

Ossie 0.3 import maps nonportable_extensions entries into the existing native extension values:
serialize each object data to JSON text. Modern export maps native customExtensions to
nonportable_extensions and parses each data string as an object. Legacy export retains the existing
custom_extensions/string-payload mapping. These conversions occur at every extension-bearing level:
model, dataset, field, relationship, and both metric scopes.

Configure BigDecimal for untyped fractional values and lossless integer handling. Do not parse through
Double, coerce numbers to strings, or lose nested arrays/booleans/nulls. Object key ordering and decimal
lexical spelling need not be byte-identical; JSON value semantics must be preserved. Reject duplicate
keys or trailing content that would make conversion ambiguous.

A native extension string containing an array, scalar, null, or invalid JSON remains readable under
the existing native contract but cannot be exported as compliant 0.3 object data. Return a precise
metadata path and conversion error; do not wrap it in {"value":...}, omit it, or rewrite history.
Nonempty opaque vendor names are accepted according to the modern schema.

The Gravitino-properties carrier already uses a reserved vendor extension. Preserve its identity and
collision checks; modern export emits its property map as an object, modern import serializes it back
for the existing extractor, and legacy mapping stays unchanged. Do not confuse arbitrary business
extensions with that reserved carrier. Test properties and business extensions together.

The native extension representation therefore does not require new client-version classification
or a separate database decoder.
Only members that actually change the native DTO shape require modern understanding.

## 7. Persistence and database impact

### Existing layout and proposed changes

The schema at the audited commit uses semantic_model_meta for model identity and pointers,
semantic_model_version_info for revision snapshots, and semantic_model_metric_meta for internal
model-metric IDs. It is not described here as a final released 2.0.0 schema.

No new tables, columns, indexes, or SQL upgrade scripts are required by this design:

| Existing storage | Content change | Required code change |
|---|---|---|
| version_info.datasets JSON text | Nested metrics, sql, field and metric display names and extended metadata | DatasetDTO, converter, readers/writers and fixture tests |
| version_info.metrics JSON text | Model metric sql, display names and extended metadata | ExpressionDTO and snapshot/discovery decoding |
| version_info.relationships and nested extension values | Optional cardinality and existing customExtensions | Preserve absent versus explicit cardinality and JSON-text extension payloads |
| version_info.custom_extensions | Same root extension JSON array with JSON-text payloads | No column rename or parallel column |
| version_info.properties, audit, version and publication metadata | Existing representation | No format discriminator derived from editable properties |
| semantic_model_metric_meta | Existing model-only identities | No scope/dataset columns or new reconciliation |
| Existing source indexes | Existing resolved relation sources | No new source kind or structural migration |

Use one backward-compatible decoder with optional new fields. Historical JSON lacking the new members
maps to the existing values. Read-time builders must continue accepting supported legacy fixtures;
new-write validators must not make old revisions unreadable. No per-revision encoding marker is
needed, and such a marker would not protect an old binary that does not understand it.

Modern and legacy snapshots can coexist for one model. Do not rewrite history, change revision IDs,
or migrate old expressions just because a new server reads them. Publication preserves definition
content and existing audit/status rules. Restore-via-replacement creates a new validated write and
uses the same client-version/revision protection. Current pointers, complete snapshots, and existing
model-level metric reconciliation remain transactional.

### Storage verification

Run against MySQL, PostgreSQL, and H2 even without DDL changes. Test legacy snapshots, modern dataset
metrics, sql-only and dual expressions, typed metadata, cardinality, exact extension JSON values,
drafts/active revisions, publication, deletion, failed replacements, and unchanged model IDs. Verify row counts, revision IDs,
payload checksums for untouched rows, and publication metadata before and after upgrade tests.

Removing DDL does not establish binary downgrade safety: an old server may reject new JSON members
or an old write path may lose them. Test this separately rather than assuming JSON columns guarantee
compatibility. Future scoped identity consumers or new source kinds require their own schema design.

## 8. Model version, writes, and JSON/YAML interchange

### Model-owned export version

Reuse SemanticModel.PROPERTY_OSSIE_VERSION (ossie-version). Import already stores the document's
version, and OssieDocumentConverter.exportDocument already selects version from this property. Extend
that existing dispatch to the release-specific mapping instead of adding a global legacy target or
a separate export-target parameter. A model has one declared portable version matching its content.

At the implementation release, set OssieVersion.DEFAULT_VERSION to the version declared by the pinned
0.3 release specification. This is an explicit default behavior change for newly created models and
must appear in release notes. Do not assume the artifact tag is the schema's literal version value.
Existing models and retained revisions keep their stored ossie-version; do not backfill them to the
new default. If a historical supported fixture has no stored property, use the documented legacy
fallback for reading/exporting it, not the new-create default. Test this before changing the constant.

### Validate candidate version and content atomically

For create and complete replacement, determine the final property map and definition, then validate
their consistency. Reject any member requiring T (section 4) in a legacy-version model. Return an actionable
error asking the caller to update ossie-version. Do not bump it silently. A caller may explicitly
update the property and definition in the same atomic alter request with expectedRevision; validate
the final candidate rather than rejecting a temporary intermediate state between changes.

A properties-only change back to a legacy version is rejected if the existing definition contains
new members. Removing ossie-version must not reset a modern model to a legacy fallback or silently
change its contract; reject removal of this system version property and require an explicit supported
value. Ordinary unrelated property changes remain cheap and do not revisit source catalogs. The
consistency check examines the already stored definition, not an old client's read projection.

Verify all version-specific requirements, including whether extension JSON text can map to modern
object data. A legacy extension containing a non-object payload remains readable/exportable in its
legacy model, but an explicit upgrade of that model's version fails with the extension path until the
caller fixes it. No write declares a modern export format it cannot represent under the profile.

Version rules apply to new writes only; historical loads do not run new validators. Publishing a
historical supported revision preserves its version/content and introduces no definition replacement.
If content cannot be exported under its declared version because of corruption or an unsupported
historical shape, fail explicitly rather than relabel it or drop members. Old clients cannot bypass
the content-based replacement guard by changing the version property in the incoming request.

### Interchange mapping and validation boundary

Reuse existing JSON/YAML import, export, and conversion APIs. They already use flat single-model
documents. Reject multi-model input rather than selecting its first model. Route each model's stored
version through a registry of known released or explicitly supported legacy shapes; a nonblank
version alone is insufficient. Do not claim every historical document sharing a dev label is supported.

Use the source mapping in section 2 for the proposed 0.3 adapter. Confirm the canonical export shape
against the release. Check both source forms, quoted and dotted parts, invalid identifiers and
authorization failures. Each version accepts only its own schema members. There are no transitional
expression input aliases. Keep native dialects and CustomExtension APIs
stable; portable renames belong in target-version adapters. Do not implement an intermediate
pre-release mapping and call it released 0.3 support. Explicit off-version conversion tooling, if
needed later, is a separate operation that cannot silently mutate the model or change export defaults.

### Historical development versions

Documents produced before Ossie #817 can declare version: 0.3.0.dev0 while using dialects.
Do not route a development label to the released 0.3 adapter based on its version prefix.
For new imports and document conversion, select a supported released version/profile; there is no
blanket acceptance of 0.3.0.dev* or inference from the dialect member alone. Unsupported development
versions fail before persistence with the declared version, the failing metadata path where applicable,
and guidance to re-export using a supported legacy format or the finalized release format once
available. An example diagnostic is: "Unsupported pre-release Ossie version '0.3.0.dev0'; re-export
using a supported Ossie version." Do not relabel the document or drop members to make it pass.
This rejection of new imports is a behavior change from Gravitino 2.0.0 and must be called out in
release notes, together with supported-version and re-export guidance.

Already-stored models require a separate compatibility path. Gravitino 2.0.0 accepts a nonempty
version label while validating the content against the 0.2 shape, so an existing model can carry
0.3.0.dev0 without containing 0.3 data. Loading existing native models and retained revisions must
not select an import adapter or run new document-version validators. Preserve their stored
ossie-version, definitions, revisions, publication metadata, and AI context.

For models and revisions already stored under the 2.0.0 contract with development labels and
0.2-shaped content, continue exporting through the existing 0.2 mapping, as 2.0.0 does, retaining the
stored label. This is historical export compatibility, not released 0.3 support or permission to
accept the same label on a new import. Do not migrate stored data, rewrite its version, or require
re-export guidance instead of a previously working export. This path does not accept arbitrary
modern content under a development label; genuinely unrepresentable/corrupt content receives a
path-specific error without changing storage. An explicit migration to a released version still
uses candidate-version/content validation and expectedRevision.

Add upgrade fixtures persisted using actual 2.0.0 artifacts, including the pre-#817 0.3.0.dev0 example.
Verify that native load, history, and 0.2-mapped JSON/YAML export keep working with unchanged labels,
expressions, AI context, revisions, and publication metadata. Separately verify that new imports of
unsupported development versions fail without writes, including re-import of the historical export
until the producer explicitly converts it to a supported version. Test explicit migration too.
The supplied fixture records reported behavior; it does not replace the released-artifact tests.

### User-provided pre-#817 regression example

[MehulBatra supplied this minimal fixture](https://github.com/apache/gravitino/pull/15482#issuecomment-7375758166),
produced with the Ossie Python SDK at d700cde. The reporter states that it imports on Gravitino main
at 19e44f9 as revision 1 with PUBLISHED status, and accepted clear-error/re-export guidance for
new imports. Historical exports follow the separate compatibility policy above.
This is reported behavior, not an independently reproduced import or ClickHouse execution test.

```yaml
version: 0.3.0.dev0
name: shop
description: Minimal pre-apache/ossie#817 model (written with the Ossie Python SDK at d700cde) on ClickHouse.
ai_context:
  instructions: Always read orders with FINAL (ReplacingMergeTree).
datasets:
  - name: orders
    source: clickhouse.app.orders
    primary_key: [id]
    fields:
      - name: id
        expression:
          dialects:
            - dialect: CLICKHOUSE
              expression: id
      - name: amount_usd
        expression:
          dialects:
            - dialect: CLICKHOUSE
              expression: amount_cents / 100
metrics:
  - name: revenue
    expression:
      dialects:
        - dialect: CLICKHOUSE
          expression: sumIf(orders.amount_cents, orders.status != 3) / 100
    description: Revenue in US dollars, excluding refunded orders.
```

Use this example for import/conversion diagnostics and upgrade regression tests. New import of this
unsupported development version must return the actionable pre-release error
above without persisting a model or revision. For a native snapshot previously imported from this
example, load and history must retain its stored version, field and metric expressions, AI context,
and existing revision/publication metadata. Export of the already-stored 2.0.0-shaped snapshot must
continue using the 0.2 mapping and
retain the development label without changing storage; rejection applies to a new import, not this
historical export.
After an explicit migration to a supported version, verify that the revenue predicate and arithmetic
and the AI instructions survive export/re-import. Metadata preservation does not verify FINAL
behavior or execute the ClickHouse expressions.

### Version-specific expression members

Accept only the expression members defined by the selected document version. A supported legacy
0.2 document uses dialects; a released 0.3 document uses nonportable_dialects if confirmed by the
release schema. Reject dialects in a 0.3 document rather than normalizing it into a schema-valid
member. Do not accept both spellings as aliases, even when their values are equal. Native
Expression.dialects and strict native REST DTO behavior remain unchanged.

Export emits the selected version's canonical members. The historical export path above preserves
the 2.0.0 mapping for already-stored development-labeled models; it does not introduce an input alias.
Any demonstrated need for transitional aliases after the release requires a separate review.

Fixtures cover version-specific member acceptance and wrong-version/both-name rejection in JSON/YAML
for fields and both metric scopes, canonical export, malformed arrays and duplicate dialects,
and storage/revision/AI-context preservation. For modern expressions, store top-level sql and opaque
nonportable_dialects entries as-is, including OSSIE_SQL_2026, with no precedence or equivalence rule.
Exercise editing either representation without modifying the other. Include the pre-#817 fixture in
upgrade and new-import rejection tests; metadata tests do not cover ClickHouse execution.

After the release is pinned, regenerate the complete member/variant inventory and JSON/YAML golden
fixtures, validate against its schema and existing profile restrictions, and test semantic round trips.
Preserve optionality, order where defined, safe quoting, multiline SQL, AI-context variants/additional
properties, all data types, and exact extension JSON values. Comments and original formatting need
not round-trip. Parser/planner semantic verification remains separate from format support.



## 9. Java/Python clients, MCP, and UI

### SDKs

Extend Dataset, Expression, Field, Metric and Relationship values and DTOs. Preserve existing
constructors, getters and default operations. Expose nullable members without synthesizing defaults.
Add optional dataset on existing metric info and explicit info scope options. Do not
create duplicate reference/info types. Reuse the existing X-Client-Version header, keep expectedRevision, and
surface compatibility failures with upgrade guidance. Use existing server version metadata rather
than a new endpoint. A current SDK sends its normal version. Application code that rebuilds a definition remains
responsible for replacement completeness; do not add a second contract declaration.

Test actual released old clients, not only new clients with null new fields. Verify new clients with
old servers, disabled/default Java version checks, same-major/minor patch differences, and Python
behavior. Readable JSON text extensions remain compatible without a second extension model.

### MCP

Preserve dictionary-based definition and update transport and precise JSON response values. Add
scope/dataset arguments for metric-info discovery. Keep
identifier discovery and old defaults unchanged. MCP passes complete dictionaries through; use
its existing client version behavior and the
server's missing-header convention, not a new capability assertion.

Update registered-tool descriptions for dataset versus model metrics, portable sql versus opaque
dialect entries, display hints, cardinality, revision and client-version replacement rules,
metadata-only behavior, and source restrictions. Report failures explicitly.
Existing native tools are in scope; do not claim interchange tools exist
if not registered. Tests must exercise registered tools and REST helpers, not only dictionary copying.

### Web UI

Extend existing authoring, details, metadata editing, revision, import, and export flows:

- Show dataset metrics inside dataset details and distinguish them from model-level metrics.
- Include dataset identity in metadata-edit targets; same-named metrics must not overwrite each other.
- Accept sql-only expressions and display/edit portable sql separately from opaque dialect entries,
  with no precedence rule.
- Validate dataset metrics and field/metric collisions; preserve unedited definition members.
- Display extension JSON through existing native string values, with object-conversion diagnostics for
  modern export. Do not replace native data with a mutable object or silently reformat untouched text.
- Show display names with stable identifiers. Honor hidden in pickers and keep hidden items
  accessible in the editor. Preserve group order and expose only the hints valid for each type.
- Show relationship direction and distinguish implicit ManyToOne from an explicit selection.
  Opening and saving an unrelated edit must not materialize defaults.
- Keep the existing source identifier UI and explain intentional source/profile restrictions.
- Keep expectedRevision and the existing client-version convention; do not silently retry conflicts.
- Render historical definitions without forcing new validation; export according to the model's
  ossie-version and expose an explicit version-edit workflow.
- Gate modern authoring using existing server version metadata and deployment enablement policy.

The UI ships with the server and should receive the complete definition using the existing current
version convention. Test separately deployed/stale UI bundles with explicit old versions: reads use
the documented projection and destructive replacement is rejected. Upgrade bundles before enabling
modern model writes for their users. Browser tests must verify create/load/edit/history/export behavior,
not only utility functions that retain extra fields.

## 10. Upgrade and recovery

This proposed rollout remains subject to whole-design re-review after the formal Ossie release;
it is not an approved implementation or deployment plan.

1. Freeze legacy API/document/database fixtures and define the first supporting release.
2. Deploy new servers with optional-field readers and compatibility guards, modern writes disabled.
   No DDL/backfill is required; verify all three database backends with existing snapshots.
3. Upgrade Java/Python consumers, MCP, and UI; test old/new combinations and clear incompatibility errors.
4. Ensure every serving node reads modern snapshots, then enable modern writes under a consistent
   deployment policy. No node can bypass the guard through import or alternate write paths. Publication remains subject to fleet compatibility, not
client-version replacement negotiation.
5. Monitor compatibility/conversion failures and conflicts without unnecessarily logging SQL or data.

Mixed nodes may process legacy data only while modern writes stay disabled. No new dataset identity
rows are introduced, so there is no new scoped-identity reconciliation hazard. However, old DTOs
still cannot read/retain new JSON members; this alone blocks mixed-version modern writes.

Before modern content is persisted, rollback follows the verified legacy snapshot tests. After modern
content exists, rollback to an unmodified old binary is unsupported unless a verified compatibility
binary is used or traffic is stopped and a consistent pre-enable backup is restored. Losing newer
writes must be an explicit recovery decision. A lossy export or dropping JSON members is not a safe
rollback. A model-version change is explicit and must be representable; exported data follows the stored version.

## 11. Implementation changes and tests

| Area | Concrete changes | Verification |
|---|---|---|
| api/.../semantic/ | Dataset metrics, sql, display names, typed metadata, cardinality; default nullable dataset(); scoped info overload | Value-model/API compatibility and old implementor tests |
| common/.../dto/semantic/ and util converters | All new optional members and info scope; unchanged customExtensions type | Null/empty/order/copying, unknown member rejection, precise JSON tests |
| common/.../dto/requests and server request handling | Existing client version, revision check, stored-content replacement guard and final version/content checks | Raw old/new requests, direct and HTTP entry points |
| core dispatchers/hooks/events and managed operations | Protect replace/import, project read DTOs only, preserve publication behavior and full event content | No bypass, failure atomicity, concurrent upgrade/replacement |
| core relational PO/converters, metric services and SQL projections | One decoder, optional nested members, datasets in scoped info projection; no DDL or identity changes | MySQL/PostgreSQL/H2 snapshots, active/draft/publication tests |
| common/.../semantic/OssieDocumentConverter.java and fixtures | Release-version adapters, model-owned export, extension/properties adapters, post-finalization manifest | YAML/JSON golden fixtures, pinned schema and local checks |
| clients/client-java and clients/client-python semantic operations/DTOs | Existing client/server version reuse, new members and info scope | Released old clients plus modern/old-server matrix |
| mcp-server semantic_model tools/client/helpers | Info scope options and existing dictionary/version transport | Registered-tool integration and no-loss tests |
| web-v2 semanticModel/semanticMetadata utilities, API/store, dialogs/details/expression/export | Scoped metrics, display hints, cardinality, dataset targets, existing extension UI adaptation, version/guard errors | Unit/store concurrency and browser tests |
| docs/open-api and user/client/MCP/UI docs | Requests, nullable dataset, scope, headers/errors, intentional restrictions and upgrade guide | OpenAPI build and examples verified against implementation |

Minimum regression cases include: a matching revision with an old client still fails modern replacement;
modern intentional removal succeeds; a stale revision changes nothing; unknown modern members are
rejected by old nested server DTOs; legacy revisions remain readable; dataset/model same-named metrics
are distinct; default discovery is unchanged; legacy sql projection is response-only and preserves
the original opaque dialect entries in storage;
extensions preserve exact JSON numbers; unsupported 0.3 source forms have documented diagnostics;
version-specific expression members and canonical output follow section 8, with no input aliases;
already-stored development-labeled 0.2-shaped models remain exportable while new imports are rejected;
modern sql and opaque dialect entries coexist unchanged with no precedence;
and the two business fixtures retain all aggregation references and predicates end to end.
Also cover missing/blank/old/current client versions, publication without replacement guards, model
version downgrade/removal, combined version+definition updates, explicit upgrade of legacy extension
payloads, and the changed new-create default versus unchanged stored/historical versions.

For each independently representable member in section 4, test a model where only that member
requires T. Verify an old
client can read the projection but cannot replace the model even with a matching revision. Test
metadata on fields and both metric scopes, including false, empty collections, invalid enums and
wrong-object properties. Verify dotted identifier parts and omitted versus explicit cardinality
across native edits, history and JSON/YAML export. Verify MCP and UI retain unedited hidden members.

Run fixture coverage over every pinned schema member/variant, including each intentional restriction.
Metadata tests do not substitute for query-time execution tests, nor for released-client/backend/browser
integration. No such future implementation checks are claimed complete by this design document.

## 12. Implementation plan

Use #15473 as the umbrella. After Ossie 0.3.0-incubating is formally released and the whole design
is re-reviewed and agreed against the pinned release, open exactly three implementation sub-issues,
one per planned implementation PR, and link each PR to its own sub-issue and the umbrella. Do not
create the implementation issues/PRs or begin code implementation before the formal release and
subsequent design agreement.

| Implementation PR | Scope | Depends on | Exit condition |
|---|---|---|---|
| P1: native/backend compatibility | Dataset metrics, sql, display names, typed metadata and cardinality in native values/DTOs, storage readers, client-version replacement guard/read projection, lifecycle and Java/Python SDK support; no database DDL | Formal Ossie release, whole-design re-review/agreement and its sub-issue | Old/new client matrix; three-backend history/publication; failure atomicity; modern writes still disabled |
| P2: discovery and interchange | Existing metric-info type with nullable dataset and scope; release-pinned JSON/YAML including both source forms, typed metadata and cardinality; single extension-model conversion | P1 and its own sub-issue | Default compatibility, scoped discovery/auth, member manifest, exact-value round trips and restriction diagnostics |
| P3: UI/MCP and upgrade delivery | Display hints, hidden items and relationship direction in existing UI and tools, version conventions, browser/tool tests, release/upgrade/recovery documentation and enablement checks | P1, P2 and its own sub-issue | User-facing no-loss paths verified; version combinations covered; all readers compatible before modern writes |

Gravitino-side compatibility/discovery/extension/storage decisions can be reviewed while Ossie
stabilizes. Implementation is paused for all three PRs, including P1; do not open implementation
sub-issues or PRs before the formal release and subsequent whole-design agreement. After release,
reconcile all proposed native members, source and interchange mappings, fixtures, and upgrade
and rollout (section 10) against the pinned release. Specification finalization alone does not lift
the hold. These dependencies do not add a fourth implementation PR.

Keep tests and fixtures with their implementation, not in separate cleanup PRs. Each PR builds and
is reviewable against main; internal commits/subtasks do not create more public PRs. Feature enablement
is a release/deployment decision, not another implementation PR by default. Reassess a boundary only
if the actual diff is too large for effective review.

Follow existing English documentation/Javadoc, API compatibility, import/style, authorization/event,
and transaction conventions. Run Spotless and relevant Java/Python/UI/MCP suites; storage integration
covers supported backends. OpenAPI changes require `./gradlew :docs:build`; Docker tests use the
repository tags and flags. Avoid dependency changes that force unrelated connector/runtime upgrades.

## References

- [Reviewed development schema](https://github.com/apache/ossie/blob/edc3a0ce7f2320af3d0364fc95d8895374cbfc17/core-spec/ossie-schema.json).
- [Reviewed core specification](https://github.com/apache/ossie/blob/edc3a0ce7f2320af3d0364fc95d8895374cbfc17/core-spec/spec.md).
- [Upstream serialization fixtures](https://github.com/apache/ossie/blob/edc3a0ce7f2320af3d0364fc95d8895374cbfc17/python/tests/test_serialization.py).

- [Existing Semantic Model design at the audited commit](https://github.com/apache/gravitino/blob/d44140c38146abaf960d851ae66d265f216aa601/design-docs/gravitino-semantic-model-design.md).
- [Historical development specification, not the release target](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/spec.md).
- [Historical development expression language](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/expression_language.md).
- [Historical development JSON Schema](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/ossie-schema.json).

- [Release timing and version compatibility review](https://github.com/apache/gravitino/pull/15482#pullrequestreview-6133582442).
- [Implementation hold and follow-up design review](https://github.com/apache/gravitino/pull/15482#issuecomment-7397681944).
- [Relationship cardinality use case for post-release review](https://github.com/apache/gravitino/pull/15482#issuecomment-7581563524).
