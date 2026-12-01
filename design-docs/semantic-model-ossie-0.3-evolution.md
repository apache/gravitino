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
fragmented governance. The intended representation is:

```yaml
version: 0.3.0.dev0
name: orders_model
datasets:
  - name: orders
    source: sales.public.orders
    fields:
      - name: amount
        expression:
          sql: amount
      - name: dt
        expression:
          sql: dt
    metrics:
      - name: revenue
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

### Pinning policy

Proposed target: Ossie `0.3.0.dev0` at
[`4366ddaeb96f95908c19254aef1eaa9a73ebdc46`](https://github.com/apache/ossie/tree/4366ddaeb96f95908c19254aef1eaa9a73ebdc46).
Use the same revision for schema, model-local rules, expression semantics, and golden fixtures.
Legacy baseline: `0.2.0.dev0` at
[`88e0011148283302c9a04cd0287e00e0b9d87354`](https://github.com/apache/ossie/tree/88e0011148283302c9a04cd0287e00e0b9d87354),
plus existing Gravitino fixtures and documented native extensions.

The SHA is immutable; its development version label is not a stable release. Confirm with the Ossie
community whether a 0.3 release or stable tag is near before finalizing the implementation baseline.
No release schedule is assumed. Re-pin only for a blocking defect, an agreed required capability,
or an agreed stable release; each update requires a diff, compatibility assessment, fixtures, and
review. Do not automatically follow main. Reassess at design approval and before enabling writes.

### Complete coverage within existing design boundaries

Cover every member and variant of the pinned core schema in JSON and YAML **except explicitly
documented intentional restrictions of the existing Gravitino design**. Coverage means each schema
member/variant has a supported mapping or an explicit, tested restriction, not that upgrading Ossie
requires removing unrelated design boundaries. No additional restrictions may be hidden as omissions.

| Object | Members and variants | Mapping or restriction |
|---|---|---|
| Document | version, name, description, ai_context, datasets, relationships, metrics, nonportable_extensions | Existing flat single-model converter; version registry, model name/comment, complete definition |
| Dataset | name, source, primary_key, unique_keys, description, ai_context, fields, metrics, nonportable_extensions | Add metrics; retain existing relation-source binding and key rules |
| Field | name, expression, dimension, label, description, datatype, ai_context, nonportable_extensions | Full existing mapping plus sql; dimension.is_time omitted/true/false and empty dimension fixtures |
| Metric in either scope | name, expression, description, datatype, ai_context, nonportable_extensions | Same Metric value; preserve placement, no flattening |
| Relationship | name, from, to, from_columns, to_columns, ai_context, nonportable_extensions | Retain compound-key order and existing reference checks |
| Expression | sql only, dialects only, both; dialect/expression per entry | Preserve both; sql authoritative for OSSIE_SQL_2026 |
| AIContext | String or object with instructions, synonyms, examples, arbitrary additional properties | Preserve deep JSON values and exact numbers on all supported objects |
| Extensions | vendor_name plus object data | Adapt to existing CustomExtension JSON-text payload, section 6 |
| DataType | String, Integer, Decimal, Float, Boolean, Date, Time, DateTime, DateTimeTz, Opaque | Preserve every enum and omission; no invented types |
| Dialect/Vendor | Arbitrary nonempty strings | Preserve exact values; schema examples are not enums |
| Optional members | Absent/empty collections where valid, omitted nullable native fields, Unicode names | Do not emit unsupported JSON null or alter ordering/identity |

The existing native source is a NameIdentifier resolved through Gravitino catalog metadata. A raw SQL
query or arbitrary unresolved source string allowed by the broader Ossie description remains outside
this profile. Import must return a path-specific source error, not invent a table name or silently
change text. Do not add sourceText, a source union, unresolved-source persistence, or a new lineage
policy as part of this upgrade. Expanding source kinds requires a separate use case and design.
Sources that use the existing identifier grammar must round-trip using existing escaping rules;
ambiguous/unrepresentable forms receive an explicit error.

Retain existing catalog-backed source authorization, key/reference validation, naming rules, and
native-versus-portable model separation. Record each restriction with its rationale and negative
fixture. New sql/dataset metrics within this profile must not be rejected merely because the old
DTOs cannot represent them. Preserve the distinction between valid format and valid model-local
references. Metadata preservation is not SQL or engine semantic verification.

Vendor and dialect schemas at the target accept arbitrary nonempty strings; do not retain the legacy
Dialect enum as a modern restriction. The legacy converter must diagnose custom values it cannot
export under its own target instead of renaming them.

Maintain a fixture manifest enumerating root/$defs members and variants. Each entry links JSON/YAML,
DTO, storage, and consumer tests, or the documented restriction test. Schema updates fail coverage
checks until the manifest is reviewed. Do not claim support for future snapshots or optional external
vendor specifications based on this core-schema profile.

## 3. Native values and validation

Add optional Metric[] metrics to Dataset and optional String sql to Expression, with Java builders,
Python values, DTOs, defensive copying, equality, and serialization. Preserve existing constructors,
getters, and absent/empty distinctions where applicable. Reuse Metric for both scopes.

An expression contains nonblank sql, nonempty dialects, or both. Preserve both representations; sql
is authoritative if an OSSIE_SQL_2026 dialect entry also exists. Do not rewrite or silently discard
the secondary representation. An edited dialect must not be presented as effective portable SQL if
sql is still authoritative.

Dataset fields and metrics share a local namespace; enforce collisions under reviewed name rules.
Model metrics and different datasets may have same-named metrics because scope disambiguates them.
Dataset expressions use local fields or source.column; model expressions use dataset.field and may
use AGG(dataset.metric). Preserve the pinned AGG(source.measure) representation within supported
sources without claiming Gravitino knows which columns are measures.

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
verify it in the client/server matrix. Unknown export options must not be silently assumed supported:
select an explicit modern target only on a supported server. Raw applications that disable client
checks remain responsible for version handling; server validation still rejects unsupported payloads.
Do not weaken unknown-member rejection to accept the upgrade.

### Old client to new server: explicit operation contract

Keep a proposed `X-Gravitino-Semantic-Contract: 2` header to declare understanding of the new native
members. Absence means the existing contract, 1. This is a cooperative representation declaration,
not an authorization credential or Ossie version. Java direct operations carry equivalent options
through dispatchers; no unsafe bypass is allowed outside REST.

Compute requiredContract from stored content: dataset metrics and portable sql require 2. Existing
customExtensions and JSON-text data alone do not require 2, regardless of whether the model was
imported from an Ossie 0.3 document. No persisted format marker or user-editable version property
controls this calculation.

| Operation | Contract 1 | Contract 2 |
|---|---|---|
| Load legacy definition/revision | Existing complete representation | Same definition; no automatic migration |
| Load definition needing new native members | Clear compatibility error, no partial editable projection | Complete definition |
| List model IDs/revision metadata | Existing behavior | Additive metadata permitted |
| Create/replace legacy definition | Existing validation and replacement revision precondition | Same behavior |
| Create modern definition | Reject unsupported content | Allow only after deployment enablement |
| Replace current modern definition | Reject even when expectedRevision matches | Allow with expectedRevision and normal validation |
| Rename/comment/property changes | Operate on the full stored definition; preserve new members | Same |
| Publish modern retained revision | Require the modern operation contract | Existing authorization/publication rules apply |

A server receiving an old replacement cannot distinguish accidental omission from deliberate deletion.
Do not auto-merge missing members. A modern caller may deliberately remove new members while supplying
the declaration and revision. Existing history remains unchanged. Reject incompatible operations with
a stable compatibility error (proposed HTTP 409), distinct from stale revision and invalid input.

Validate unsupported request members before DTO conversion can discard them. In the replacement
transaction, load the complete current definition, check expectedRevision and requiredContract,
validate the proposed definition, and persist using existing transaction/version checks. An overlapping
upgrade must cause a revision failure. Failed guards produce no visible new revision or identity
changes. Cover native Java, REST, import-with-replacement, publication, SDKs, MCP, and UI.

Preserve existing legacy safe operations. Do not introduce a global old-client ban. Read protection
applies to the representation returned, not to the provenance version label.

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
Reject scope with identifier-only discovery rather than inventing NameIdentifier encodings. Modern
scoped calls declare contract 2. Preserve catalog-relative namespace normalization.

Read datasets and metrics from each selected active snapshot in the existing metric service/query
projection, then construct existing info objects. Do not require identity joins or perform a full load
per metric. Sort by model, fixed MODEL/DATASET scope order, dataset, then metric name. Enforce enclosing
model visibility. Missing/unreadable selected snapshots fail the request, not a partial successful list.
Results for one model use one committed snapshot; there is no new global snapshot promise.

Identifier-only legacy discovery can remain available. Legacy info discovery checks the representation
of each returned model metric; if any selected metric contains sql it cannot return, reject the entire
request rather than strip it. A dataset metric elsewhere in the model does not make an independently
returned legacy model metric incompatible. Full model loads still check the complete definition.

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

The native extension representation therefore does not select a client contract or database decoder.
Only members that actually change the native DTO shape require modern understanding.

## 7. Persistence and database impact

### Existing layout and proposed changes

The schema at the audited commit uses semantic_model_meta for model identity and pointers,
semantic_model_version_info for revision snapshots, and semantic_model_metric_meta for internal
model-metric IDs. It is not described here as a final released 2.0.0 schema.

No new tables, columns, indexes, or SQL upgrade scripts are required by this design:

| Existing storage | Content change | Required code change |
|---|---|---|
| version_info.datasets JSON text | Optional nested metrics; expressions can include sql | DatasetDTO, converter, readers/writers and fixture tests |
| version_info.metrics JSON text | Optional sql within model metric expressions | ExpressionDTO and snapshot/discovery decoding |
| version_info.relationships and nested extension values | Same native customExtensions/string data representation | Preserve existing serialization; interchange handles object conversion |
| version_info.custom_extensions | Same root extension JSON array with JSON-text payloads | No column rename or parallel column |
| version_info.properties, audit, version and publication metadata | Existing representation | No format discriminator derived from editable properties |
| semantic_model_metric_meta | Existing model-only identities | No scope/dataset columns or new reconciliation |
| Existing source indexes | Existing resolved relation sources | No new source kind or structural migration |

Use one backward-compatible decoder with optional new fields. Historical JSON lacking sql/metrics
maps to the existing values. Read-time builders must continue accepting supported legacy fixtures;
new-write validators must not make old revisions unreadable. No per-revision encoding marker is
needed, and such a marker would not protect an old binary that does not understand it.

Modern and legacy snapshots can coexist for one model. Do not rewrite history, change revision IDs,
or migrate old expressions just because a new server reads them. Publication preserves definition
content and existing audit/status rules. Restore-via-replacement creates a new validated write and
uses the same contract/revision protection. Current pointers, complete snapshots, and existing
model-level metric reconciliation remain transactional.

### Storage verification

Run against MySQL, PostgreSQL, and H2 even without DDL changes. Test legacy snapshots, modern dataset
metrics, sql-only and dual expressions, exact extension JSON values, drafts/active revisions,
publication, deletion, failed replacements, and unchanged model IDs. Verify row counts, revision IDs,
payload checksums for untouched rows, and publication metadata before and after upgrade tests.

Removing DDL does not establish binary downgrade safety: an old server may reject new JSON members
or an old write path may lose them. Test this separately rather than assuming JSON columns guarantee
compatibility. Future scoped identity consumers or new source kinds require their own schema design.

## 8. JSON/YAML interchange

Reuse the existing converter and server import/export APIs. They already use flat single-model
documents. Do not add wrapper migration without an actual supported legacy fixture; reject multi-model
input instead of selecting the first model.

Introduce explicit pinned legacy/modern targets. Keep the current legacy export default during the
compatibility period. If content cannot be represented in that target, fail with an instruction to
select modern export. A later default change is a separate compatibility decision. Never silently
flatten dataset metrics, drop sql, or erase an intrinsic filter.

Document version routing uses a registry of known supported shapes/revisions. Both development labels
are mutable; a nonblank version is not proof of conformance. Read known legacy fixtures without
claiming every historical document carrying the same label is supported. Modern imports are mapped
to native values and use the same source/profile checks as native writes. Import-with-replacement
uses the same operation contract and revision checks.

Validate golden documents against the pinned schema, supplemented by model-local checks. Preserve
optional values and ordering where defined, safe YAML quoting, multiline SQL, AI-context variants,
arbitrary additional AI properties, all data types, and exact extension JSON values. Do not emit null
where the schema expects omission. Whitespace, comments, and quote styles need not round-trip.

Strict portable SQL semantic checks remain distinct from format/schema validation. Unsupported
validation modes must not silently claim they were performed. Exports under the legacy enum may
reject custom dialects, while modern exports accept arbitrary nonempty dialect/vendor strings.

## 9. Java/Python clients, MCP, and UI

### SDKs

Extend existing Dataset/Expression values and DTOs; preserve constructors, getters, and default
operations. Add optional dataset on existing metric info and explicit info scope options. Do not
create duplicate reference/info types. Propagate the operation contract, keep expectedRevision, and
surface compatibility failures with upgrade guidance. Use existing server version metadata rather
than a new endpoint. A new SDK must not blindly mark an old caller's replacement as modern simply
because the SDK binary is recent; require modern replacement options to assert understanding.

Test actual released old clients, not only new clients with null new fields. Verify new clients with
old servers, disabled/default Java version checks, same-major/minor patch differences, and Python
behavior. Readable JSON text extensions remain compatible without a second extension model.

### MCP

Preserve dictionary-based definition and update transport and precise JSON response values. Add
explicit operation contract options and scope/dataset arguments for metric-info discovery. Keep
identifier discovery and old defaults unchanged. Do not assert modern understanding automatically
for an unchanged caller of a generic replacement tool.

Update registered-tool descriptions for dataset versus model metrics, sql precedence, revision and
contract requirements, metadata-only behavior, and source restrictions. Failures are errors, not
empty or partial success. Existing native tools are in scope; do not claim interchange tools exist
if not registered. Tests must exercise registered tools and REST helpers, not only dictionary copying.

### Web UI

Extend existing authoring, details, metadata editing, revision, import, and export flows:

- Show dataset metrics inside dataset details and distinguish them from model-level metrics.
- Include dataset identity in metadata-edit targets; same-named metrics must not overwrite each other.
- Accept sql-only expressions and display/edit sql separately from dialects, with precedence visible.
- Validate dataset metrics and field/metric collisions; preserve unedited definition members.
- Display extension JSON through existing native string values, with object-conversion diagnostics for
  modern export. Do not replace native data with a mutable object or silently reformat untouched text.
- Keep the existing source identifier UI and explain intentional source/profile restrictions.
- Send expectedRevision and explicit modern replacement options; do not silently retry conflicts.
- Render historical definitions without forcing new validation; expose explicit export target selection.
- Gate modern authoring using existing server version metadata and deployment enablement policy.

Old UI operations remain valid for legacy definitions; modern definitions produce an actionable
compatibility error rather than a truncated editable projection. Upgrade the UI before enabling
modern model writes for its users. Browser tests must verify create/load/edit/history/export behavior,
not only utility functions that retain extra fields.

## 10. Upgrade and recovery

1. Freeze legacy API/document/database fixtures and define the first supporting release.
2. Deploy new servers with optional-field readers and compatibility guards, modern writes disabled.
   No DDL/backfill is required; verify all three database backends with existing snapshots.
3. Upgrade Java/Python consumers, MCP, and UI; test old/new combinations and clear incompatibility errors.
4. Ensure every serving node reads modern snapshots, then enable modern writes under a consistent
   deployment policy. No node can bypass the guard through import, direct operations, or publication.
5. Monitor compatibility/conversion failures and conflicts without unnecessarily logging SQL or data.

Mixed nodes may process legacy data only while modern writes stay disabled. No new dataset identity
rows are introduced, so there is no new scoped-identity reconciliation hazard. However, old DTOs
still cannot read/retain new JSON members; this alone blocks mixed-version modern writes.

Before modern content is persisted, rollback follows the verified legacy snapshot tests. After modern
content exists, rollback to an unmodified old binary is unsupported unless a verified compatibility
binary is used or traffic is stopped and a consistent pre-enable backup is restored. Losing newer
writes must be an explicit recovery decision. A lossy export or dropping JSON members is not a safe
rollback. Modern and legacy target conversion is explicit; nonrepresentable models fail conversion.

## 11. Implementation changes and tests

| Area | Concrete changes | Verification |
|---|---|---|
| api/.../semantic/{Dataset,Expression,SemanticModelMetric,SemanticModelCatalog}.java | Optional metrics/sql; default nullable dataset(); scoped info overload | Value-model/API compatibility and old implementor tests |
| common/.../dto/semantic/ and util converters | Optional metrics/sql/dataset; unchanged customExtensions type | Null/empty/order/copying, unknown member rejection, precise JSON tests |
| common/.../dto/requests and server request handling | Explicit operation context, existing revision check, guard before destructive conversion | Raw old/new requests, direct and HTTP entry points |
| core dispatchers/hooks/events and managed operations | Carry context, protect load/replace/import/publication, preserve full event content | No bypass, failure atomicity, concurrent upgrade/replacement |
| core relational PO/converters, metric services and SQL projections | One decoder, optional nested members, datasets in scoped info projection; no DDL or identity changes | MySQL/PostgreSQL/H2 snapshots, active/draft/publication tests |
| common/.../semantic/OssieDocumentConverter.java and fixtures | Pinned target mappings, object/JSON-text extension adapter, properties carrier, all-member manifest | YAML/JSON golden fixtures, pinned schema and local checks |
| clients/client-java and clients/client-python semantic operations/DTOs | Server version reuse, explicit modern options, new members and info scope | Released old clients plus modern/old-server matrix |
| mcp-server semantic_model tools/client/helpers | Explicit scope and contract options with existing dictionary transport | Registered-tool integration and no-loss tests |
| web-v2 semanticModel/semanticMetadata utilities, API/store, dialogs/details/expression/export | New metrics/sql behavior, dataset targets, existing extension UI adaptation, version/guard errors | Unit/store concurrency and browser tests |
| docs/open-api and user/client/MCP/UI docs | Requests, nullable dataset, scope, headers/errors, intentional restrictions and upgrade guide | OpenAPI build and examples verified against implementation |

Minimum regression cases include: a matching revision with an old client still fails modern replacement;
modern intentional removal succeeds; a stale revision changes nothing; unknown modern members are
rejected by old nested server DTOs; legacy revisions remain readable; dataset/model same-named metrics
are distinct; default discovery is unchanged; detailed incompatible legacy responses fail as a whole;
extensions preserve exact JSON numbers; unsupported 0.3 source forms have documented diagnostics;
and the two business fixtures retain all aggregation references and predicates end to end.

Run fixture coverage over every pinned schema member/variant, including each intentional restriction.
Metadata tests do not substitute for query-time execution tests, nor for released-client/backend/browser
integration. No such future implementation checks are claimed complete by this design document.

## 12. Implementation plan

Use #15473 as the umbrella. After this design is agreed, open exactly three implementation sub-issues,
one per planned implementation PR, and link each PR to its own sub-issue and the umbrella. Do not
create the implementation issues/PRs or begin code implementation before design agreement.

| Implementation PR | Scope | Depends on | Exit condition |
|---|---|---|---|
| P1: native/backend compatibility | Dataset metrics and sql values/DTOs, optional-field storage readers, operation guards, lifecycle and Java/Python SDK support; no database DDL | Agreed design and its sub-issue | Old/new client matrix; three-backend history/publication; failure atomicity; modern writes still disabled |
| P2: discovery and interchange | Existing metric-info type with nullable dataset and scope; pinned full-profile JSON/YAML; single extension-model conversion | P1 and its own sub-issue | Default compatibility, scoped discovery/auth, member manifest, exact-value round trips and restriction diagnostics |
| P3: UI/MCP and upgrade delivery | Existing UI flows and registered tools, explicit options, browser/tool tests, release/upgrade/recovery documentation and enablement checks | P1, P2 and its own sub-issue | User-facing no-loss paths verified; version combinations covered; all readers compatible before modern writes |

Keep tests and fixtures with their implementation, not in separate cleanup PRs. Each PR builds and
is reviewable against main; internal commits/subtasks do not create more public PRs. Feature enablement
is a release/deployment decision, not another implementation PR by default. Reassess a boundary only
if the actual diff is too large for effective review.

Follow existing English documentation/Javadoc, API compatibility, import/style, authorization/event,
and transaction conventions. Run Spotless and relevant Java/Python/UI/MCP suites; storage integration
covers supported backends. OpenAPI changes require `./gradlew :docs:build`; Docker tests use the
repository tags and flags. Avoid dependency changes that force unrelated connector/runtime upgrades.

## References

- [Existing Semantic Model design at the audited commit](https://github.com/apache/gravitino/blob/d44140c38146abaf960d851ae66d265f216aa601/design-docs/gravitino-semantic-model-design.md).
- [Pinned Ossie specification](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/spec.md).
- [Pinned expression language](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/expression_language.md).
- [Pinned JSON Schema](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/ossie-schema.json).
