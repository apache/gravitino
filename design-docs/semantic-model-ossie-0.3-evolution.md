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

## Status and decision summary

This is a design draft for [issue #15473](https://github.com/apache/gravitino/issues/15473),
not an implemented contract or a release announcement. It supplements the
[Semantic Model design](gravitino-semantic-model-design.md). Protocol names and Java signatures
below are proposed names; the behavior described here is the recommendation for review.

The primary objective is governed, reusable SQL-defined business metrics. Upgrading Ossie is the
means to express and exchange these metrics, not an independent objective. Gravitino stores,
validates within a declared boundary, governs, discovers, and exchanges definitions. It does not
plan or execute semantic queries in this proposal.

Design acceptance requirements are: complete pinned Ossie 0.3 core-format coverage, the business
use cases in section 1, community conventions, every reviewer concern, concrete frontend/backend and
database changes, a safe upgrade plan, and an Epic with independently reviewable implementation PRs.
Sections 13 through 17 make these requirements executable acceptance gates. This is still a proposal;
none of the proposed APIs, DDL, or feature gates have been implemented by writing this document.

Recommended decisions:

1. Pin one exact Ossie revision and preserve the existing native contract for legacy definitions.
2. Add dataset metrics and portable SQL across the complete native lifecycle, not only interchange.
3. Protect complete replacement on the server using an explicit client contract declaration in
   addition to the existing revision precondition.
4. Preserve existing discovery defaults and identifiers; provide explicitly scoped discovery for
   new consumers, backed by scoped metric identities.
5. Read historical snapshots without rewriting them. Mark snapshots containing new representations
   explicitly, separately from Ossie's document version.
6. Adapt Java/Python clients, MCP, and the Web UI according to their actual serialization paths.
7. Enable new-format writes only after compatible readers and replacement protection are deployed.

## 1. Business requirements and boundaries

### 1.1 Reusable foundational and composed metrics

Teams need one governed definition of revenue and order count, then reuse these definitions for
average order value and other calculations. Copying the SQL into each BI tool or AI-generated query
creates inconsistent formulas and makes lineage difficult to inspect.

The intended metadata can be represented by the proposed pinned Ossie revision:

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

The foundational metrics carry aggregation semantics. A consumer must evaluate the composed metric
in the consuming query's aggregation context, rather than treating it as a row-level column or
summing already calculated ratios. This example does not specify a zero-denominator policy; authors
and consumers must handle that according to the applicable expression semantics.

### 1.2 Full-snapshot partitions

When each daily partition contains a complete historical snapshot, aggregating several partitions
can count the same records repeatedly. An intrinsic aggregate predicate makes the selected snapshot
part of the governed metric. Both numerator and denominator in the example use the same restriction.

The date is intentionally fixed. This proposal does not define a dataset-wide filter, a dynamic
latest-successful-partition policy, or query-time enforcement. A governed source view, a separately
agreed consumer policy, or future Ossie work is needed for those requirements. AI context is advisory
and must not be presented as an enforced predicate.

### 1.3 Scope

Included: native metadata representation, model-local validation, revision persistence, metric
identity and discovery, Java/Python clients, YAML/JSON interchange, MCP, and the Web UI.

Excluded: semantic query compilation, SQL execution, unrestricted recursive metric references,
a new DERIVED/COMPOSITE metric taxonomy, materialization, Ontology management, and member-level
privileges. Query planning remains related work under
[issue #14308](https://github.com/apache/gravitino/issues/14308).

The acceptance boundary is semantic preservation across create, store, load, replace, publish,
export, and re-import. Byte-for-byte YAML preservation is not required.

## 2. Evidence and specification baselines

### 2.1 Community implementation examined

The source audit uses Apache Gravitino main commit
[`d44140c38146abaf960d851ae66d265f216aa601`](https://github.com/apache/gravitino/tree/d44140c38146abaf960d851ae66d265f216aa601),
examined on 2026-12-01. This is a development baseline, not a claim about the final 2.0.0 release.
The implementation must add fixtures and tests against the actual 2.0.0 release artifacts when
available, and review intervening changes before merging this work.

| Area | Current implementation | Consequence |
|---|---|---|
| Native definition | Dataset has fields but no metrics; Expression requires dialects | New members must cross all conversion and validation paths |
| Interchange | Flat, single-model documents with property allowlists; expression supports dialects only | Extend the existing converter; do not introduce competing APIs |
| Version handling | Document version is preserved through a Gravitino property; validation only requires nonblank text | A version string alone does not establish structural compatibility |
| Persistence | Revision snapshots contain separate datasets, metrics, relationships, and extension JSON values; reads reconstruct typed DTOs | JSON columns do not automatically preserve unsupported members |
| Metric discovery | Model-ending namespaces and model-root metric snapshots | Dataset scope needs explicit identity and discovery semantics |
| Metric identity | Separate identity records keyed by model and metric name | Extend identity reconciliation, deletion, and schema migration |
| Java client | Typed DTOs; client mapper ignores unknown properties | Successful reads can still lead to destructive replacement |
| Python client | Typed dataclass DTOs | Unknown dataset metrics and portable SQL disappear on DTO round trips |
| MCP | Dictionary-based REST requests and extracted JSON responses | Preserve dictionary transport, but upgrade contracts and write protection |
| Web UI | Definition editor, local validation, metadata editing, revisions, import/export | Update existing flows; these are not unimplemented future integrations |

Relevant implementation entry points at that commit:

- `api/.../semantic/{Dataset,Expression,CustomExtension,SemanticModelCatalog}.java`.
- `common/.../dto/semantic/` and `common/.../semantic/OssieDocumentConverter.java`.
- `common/.../dto/requests/SemanticModelUpdatesRequest.java`.
- `core/.../storage/relational/po/SemanticModelPO.java` and `SemanticModelVersionInfoPO.java`.
- `core/.../storage/relational/service/SemanticModelMetaService.java` and
  `SemanticModelMetricService.java`.
- `clients/client-java/.../ObjectMapperProvider.java` and the Python semantic DTOs.
- `mcp-server/mcp_server/tools/semantic_model.py` and
  `client/plain/plain_rest_client_semantic_model_operation.py`.
- `web-v2/web/src/lib/utils/{semanticModel,semanticMetadata}.js` and the Semantic Model UI components.

### 2.2 Target and legacy Ossie contracts

Proposed target: Apache Ossie `0.3.0.dev0` at
[`4366ddaeb96f95908c19254aef1eaa9a73ebdc46`](https://github.com/apache/ossie/tree/4366ddaeb96f95908c19254aef1eaa9a73ebdc46).
The schema, specification, expression semantics, and golden fixtures must use that same revision.

Legacy specification baseline: `0.2.0.dev0` at
[`88e0011148283302c9a04cd0287e00e0b9d87354`](https://github.com/apache/ossie/tree/88e0011148283302c9a04cd0287e00e0b9d87354),
plus actual supported Gravitino fixtures. Native Gravitino permits some values beyond its pinned
interchange schema, including opaque dialect identifiers; the migration must not narrow these by
accident.

This is an unreleased development target. A commit SHA is immutable, although the development line
and version label continue to evolve. No public release was listed during the audit; this does not
establish the community's release schedule. Before implementation, ask the Ossie community whether
a 0.3 release or stable tag is planned. No external message is implied by this draft.

Re-pin only for a blocking specification defect, an explicitly approved required capability, or an
agreed stable release. Each change requires a specification diff, compatibility assessment, updated
fixtures, and review. Do not follow upstream main automatically. Reassess the baseline at design
approval and before the first release enabling new-format writes.

### 2.3 Reproduced compatibility observations

Small experiments used the audited Python DTOs with `dataclasses-json` 0.6.7 and the audited UI
utility functions. The UI functions were loaded in Node with their lodash dependencies; a live
browser was not exercised.

| Experiment | Observed result |
|---|---|
| Python DatasetDTO reads and serializes a dataset containing metrics | Metrics are omitted |
| Python ExpressionDTO reads SQL-only expression | Serialization produces `{}`; native conversion rejects missing dialects |
| Python ExpressionDTO reads sql and dialects | Conversion succeeds, but sql is omitted |
| UI validates model-level SQL-only metric | Rejected because dialects are required |
| UI validates a dataset containing metrics | Dataset metrics are not validated |
| UI edits only model metric description through metadata utility | Dataset metrics and sql remain present |

These experiments demonstrate risk; they are not full client/server integration tests and do not
prove compatibility with a released 2.0.0 artifact. Java unknown-field behavior was verified in
source, not through a released-client round-trip experiment.

## 3. Native model evolution and validation

### 3.1 Additive model changes

Add optional dataset metrics and optional portable SQL to the immutable native model and all DTOs.
Reuse the existing Metric structure for both scopes. Update constructors/builders, defensive copies,
equality/hash behavior, serialization, Python conversions, event snapshots, and storage conversions.

Add optional sourceText for the complete Ossie source string, with the legacy source identifier
retained as an optional resolved binding in modern definitions. Section 13.2 defines the compatibility
and validation rules. This is needed to cover source strings that cannot be represented as the
existing NameIdentifier; metadata preservation does not require SQL execution.

Keep existing Java signatures usable where possible. Do not change an existing return type from
String to Map or make existing callers provide new constructor arguments. API additions must follow
the project's source/binary compatibility checks.

Preserve absent versus explicitly empty optional collections where the existing contract does so.
Keep array order through persistence and interchange. Do not turn an absent dataset metrics member
into an empty array on every read.

### 3.2 Expressions and composition

An expression must contain nonblank sql, nonempty dialects, or both. Portable sql means
OSSIE_SQL_2026 at the selected baseline. Preserve both representations if both are supplied; sql
is authoritative over an OSSIE_SQL_2026 dialect entry as required by the specification. Do not
rewrite one into the other during reads, nor silently discard a conflicting dialect representation.

Dataset metrics use declared local fields or source-qualified columns. Model metrics use qualified
dataset fields and may evaluate dataset metrics with `AGG(dataset.metric)`. The pinned rules also
allow `AGG(source.measure)` in dataset metrics for suitable measure relations. They do not permit
arbitrary metric-to-metric recursion or AGG of model-scoped metrics.

Native structural/model-local checks include:

- Required members, collection element validity, and duplicate names under the applicable existing
  name comparison rules, with differences from the pinned spec explicitly reviewed.
- Dataset field/metric name collisions, since they share one dataset-local namespace.
- Expression representation validity, duplicate dialect rules, and preservation of opaque dialect IDs.
- Existing relationship, key, source-identifier, and AI-context checks.

Do not use regexes to infer SQL references. Parser-backed checks of portable expression syntax and
reference forms must be listed separately from structural validation. Where no suitable parser is
available, report the expression as not semantically verified; do not claim full Ossie expression
conformance. Strict full-conformance import, if exposed, must reject unsupported validation rather
than silently downgrade its guarantees. Vendor SQL remains opaque.

Catalog-backed metadata checks continue to run as the author. Whether a source column is a measure,
engine-specific typing, supported source measure evaluation, SQL generation, and data authorization
belong to a consumer/planner. Storing AGG must not imply Gravitino can evaluate it.

### 3.3 Legacy expressions

Do not reclassify old expressions as the new portable sql form. New reservations such as AGG and
METRIC may change the interpretation of an older OSSIE_SQL_2026 expression. Existing persisted
expressions remain readable under their legacy contract. An explicit conversion to the new portable
contract must diagnose incompatible constructs or require a vendor-dialect representation; copying
the version string is not sufficient.

## 4. Contract negotiation and protection against destructive replacement

### 4.1 Why the revision precondition is insufficient

Current replacement already requires expectedRevision. It detects a concurrent update, but a client
can read revision 7, drop unknown members, and replace revision 7 successfully. An ordinary ETag or
hash of the original response has the same limitation: it proves freshness, not understanding.

Missing members cannot distinguish an old client's field loss from a new client's intentional
removal. Therefore do not automatically merge omitted members back into replacement requests and do
not infer understanding from User-Agent or the presence of one new field.

### 4.2 Proposed native contract declaration

Introduce an explicit Semantic Model client contract declaration. For discussion, call the existing
native contract 1 and this extension contract 2. These identify Gravitino native representations,
not Ossie versions. They are not metric types or SQL execution capabilities.

Proposed REST header: `X-Gravitino-Semantic-Contract: 2`. An absent header means contract 1.
Unsupported values are rejected. Corresponding Java operation options carry the same declaration
through server dispatchers and managed operations; enforcing only an HTTP header is insufficient.

Modern clients must discover server support before sending contract-2 content. Proposed catalog
endpoint: `GET .../catalogs/{catalog}/semantic-model-capabilities`, returning supported native
contracts, pinned import/export targets, and whether contract-2 writes are enabled. A 404 or missing
capability is not affirmative support. Reuse a suitable existing capability mechanism instead if
community review identifies one with equivalent semantics.

New clients talking to old servers continue legacy operations but must refuse modern writes before
sending them. Old servers may ignore an unknown header, so the header alone is not a safe upgrade
handshake. In a mixed-server deployment, modern writes stay disabled until every serving node
supports the new contract and all traffic is routed accordingly.

A declaration is a cooperative protocol assertion, not an authorization credential or proof that
arbitrary application code preserves data. The guarantee is that existing clients without the new
contract cannot silently destroy newly supported content through standard operations.

### 4.3 Read and write behavior

Determine the minimum representational contract from the complete stored definition and its encoding,
including dataset metrics, portable sql, sourceText, and structured extensions. Never derive it solely from an
editable Ossie-version property. Server-generated responses can expose requiredContract as metadata;
clients cannot lower it by setting a model property.

| Operation | Contract-1 client | Contract-2 client |
|---|---|---|
| Read legacy definition or retained legacy revision | Existing complete representation | Legacy content preserved; no implicit migration |
| Read definition requiring contract 2 | Explicit incompatibility error, no partial definition | Complete supported definition |
| List model identifiers and revision metadata | Continue; no definition projection | Continue, with additive contract metadata |
| Create legacy definition | Existing behavior | Allowed without forced upgrade |
| Create contract-2 definition | Reject unsupported content | Allowed when feature is enabled |
| Replace legacy definition with legacy definition | Existing expectedRevision behavior | Allowed |
| Replace definition requiring contract 2 | Reject even if expectedRevision matches | Allowed with expectedRevision and complete validation |
| Rename/comment/property changes | Preserve complete definition on server | Same |
| Publish a retained revision requiring contract 2 | Require modern operation declaration | Allow subject to existing authorization and publication rules |

Reject unsupported content before conversion can discard it. Unknown members in new writes should
produce a path-specific validation error rather than being silently ignored. This does not change
legacy read semantics for historical fixtures.

Proposed incompatibility response: HTTP 409 with a stable Semantic Model compatibility error type,
required/supplied contract, relevant revision when known, and an upgrade instruction. Keep a stale
revision distinguishable from incompatible representation. Invalid documents remain validation errors.
Final error names must fit the project's existing exception mapping.

Read rejection for modern definitions is deliberate: a truncated response is not a complete load.
This does not revoke old-client access to legacy definitions or revision metadata. No implicit
lossy read projection is introduced. An explicit projection/export can be designed separately, but
must not be passed off as a full editable definition.

### 4.4 Atomic enforcement and operation coverage

For complete replacement, validate request contract before lossy DTO conversion, load the full
current definition, verify expectedRevision, check representational compatibility, validate the new
definition, and persist under the existing concurrency/transaction rules. A concurrent upgrade
between checking and saving must fail the revision condition. No failed attempt allocates a visible
new revision or updates metric identities.

Apply equivalent protection to all destructive definition paths: REST replacement, Java direct
server calls, Python client replacement, MCP, UI, and import-with-replacement. Do not invent a new
revision rule where an existing import precondition exists; reuse it and add the contract check.
Treat a publication that activates a modern revision as a contract-sensitive operation. Safe
properties-only updates must operate on the full server-side definition and never reconstruct it
from a legacy client projection.

A modern client may intentionally delete all new members. That is allowed under contract 2, revision
and authorization checks. It does not automatically constitute a downgrade of historical snapshots.
An explicit downgrade operation must also verify legacy semantic representability.

## 5. Metric scope, discovery, identity, and governance

### 5.1 Identity

Use the logical tuple `(model identity, scope, dataset name if present, metric name)`.
Model-level and dataset-level metrics may share a name; two datasets may also have the same metric
name. Field/metric collisions within a dataset remain invalid under the selected specification.

Do not concatenate dataset and metric names with a dot as the persistent identity. Dots and escaping
would introduce ambiguous identities and affect existing names. Existing model-level metric IDs
remain unchanged during migration.

Extend existing metric identity records with non-null metric_scope and nullable dataset_name.
Existing and old-binary inserts default to MODEL (0) and NULL. DATASET (1) rows carry a nonempty
dataset_name. NULL denotes model scope and is not an encoded dataset name. Validate the pair before
persistence; do not rely on nullable database uniqueness semantics.

The audited table has no metric-name uniqueness constraint: metric_name is MEDIUMTEXT on MySQL,
and existing reconciliation enforces name identity under model-level transactional locking. Preserve
that strategy for scoped tuples rather than introducing a truncated or prefix-unique text index.
Update SQL providers, mapper results, and reconciliation on MySQL, PostgreSQL, and H2; section 14
specifies the columns and non-text indexes.

Unchanged tuples retain IDs. Removal soft-deletes the corresponding identity; re-adding follows the
existing remove/recreate identity policy. A dataset rename appears as removal and addition because
there is no stable dataset ID in the native model. This proposal does not promise identity continuity
across that rename. Model rename retains the model and existing member identities.

### 5.2 Discovery API

Keep existing `listMetrics(namespace)` and `listMetricInfos(namespace)` defaults and output shapes:
model-level metrics only, with a namespace ending at the model. Their behavior must not silently
change when dataset metrics are added.

Add explicit scoped overloads using discovery options and a new result type. Proposed Java shape:

```text
listMetrics(namespace, options): SemanticMetricReference[]
listMetricInfos(namespace, options): SemanticMetricInfo[]
options.scope = MODEL | DATASET | ALL
options.model = optional model name
options.dataset = optional dataset name
```

A dataset filter is only valid with a dataset-inclusive scope. This is an extension of discovery,
not a separate metric lifecycle service. Proposed REST uses explicit scope/filter parameters on the
existing resource; explicit scoped responses require contract 2. An omitted scope preserves the old
response even for modern clients. Validate unsupported option combinations rather than guessing.

Example reference in the new result:

```json
{
  "namespace": ["metalake", "catalog", "schema", "orders_model"],
  "scope": "DATASET",
  "dataset": "orders",
  "name": "revenue"
}
```

Metric info additionally carries the complete definition and the source model revision. A model
reference has scope MODEL and no dataset. Catalog-scoped clients retain existing namespace
normalization. Namespace length is not repurposed to infer scope.

Sort by containing model, scope in a documented fixed order, dataset, then case-sensitive metric
name. Filters and authorization must not yield partial success when a selected current snapshot is
missing or cannot be decoded. Detailed results for one model come from the same committed snapshot;
this does not promise a global transaction snapshot across every model in a schema.

For legacy default discovery, identifier-only results can remain available because they contain no
new expression representation. Detailed default discovery must check the contract required by each
returned model-level metric, including its expression and extensions. If any selected result requires
contract 2, reject the whole request for a contract-1 caller; do not return a partial list or strip
sql. A modern dataset metric elsewhere in the model does not itself make an independently returned
legacy model-level metric incompatible. Full model loads still use the complete-definition rule in
section 4.3. New result DTOs and old result DTOs must both enforce this distinction.

### 5.3 Persistence and governance integration

Existing discovery reads model-root metrics. Dataset-inclusive discovery must also read datasets
from the selected active snapshots; adding identity rows alone cannot return their definitions.
Update narrow SQL projections and decoding, avoiding a full load per metric. Reconcile identities in
the same transaction as a saved definition and publication state changes, following existing draft
and active snapshot behavior. Tests must cover the union/retention behavior already implemented for
unpublished drafts and active revisions, rather than replacing it with an unreviewed new lifecycle.

Members continue under enclosing model authorization. Extend existing member-identity consumers,
where present, to use scoped references without confusing same-named metrics. Preserve existing
model governance and cleanup behavior; adding scope does not introduce independent metric privileges.
Historical definition reads do not recreate deleted live identities.

## 6. Persistence, revisions, and migration

### 6.1 Snapshot encoding

Use additive JSON members for dataset metrics and portable sql. Introduce a private snapshot encoding
marker for any modern representation, including dataset metrics, portable sql, sourceText, or structured
extensions. A snapshot containing any of these members uses encoding 2, even if the physical change
is only an additive JSON member. This avoids contradictory interpretation across revision readers. This is a
storage discriminator, not an editable property and not a replacement for computing required client
capabilities. Recommended values: existing/null marker means encoding 1; new encoding means 2.
Exact column name is an implementation detail.

Store the marker per revision, not only on the current model. Historical revisions can differ in
representation. New-server readers dispatch to the appropriate decoder and construct a lossless
in-memory representation. Legacy extensions must retain their original string representation when
loaded; reading must not convert every legacy row into a modern object.

A snapshot written by a contract-2 client can still use legacy encoding if fully representable.
Do not upgrade a snapshot merely because the writer is new. Conversely, never write modern content
with a legacy encoding marker.

### 6.2 Historical and publication behavior

No background rewrite of existing definitions or revision numbers is required. Metadata backfills
must be idempotent and separate from semantic conversions. Loading a legacy revision must not invoke
new-write SQL or extension rules. Any unavoidable shared builder validation changes require legacy
fixtures before release; a dispatcher-level promise is insufficient if DTO conversion rejects first.

Publishing a retained legacy revision preserves its definition and original encoding. Existing
publication status/audit behavior remains intact. Publishing modern content requires a compatible
caller and all serving nodes capable of reading it. Any restore-via-new-replacement path applies the
normal new-write checks; reading history and creating a new revision are different operations.

### 6.3 Rollout and rollback

1. Capture representative legacy database snapshots and API/interchange fixtures.
2. Apply additive DDL and deploy compatible readers, replacement guards, and scoped identity support
   with modern writes disabled. Old nodes must not serve snapshots they cannot decode.
3. Deploy upgraded SDKs, MCP, and UI; run old/new client compatibility tests against the staged server.
4. Verify every serving node understands encoding 2, then enable contract-2 writes.
5. Observe compatibility errors, revision conflicts, conversion errors, and legacy usage without
   logging SQL or extension payloads unnecessarily.

A rolling deployment is safe only while modern writes are disabled, the new DDL is old-node
compatible, and old nodes do not receive existing modern data. Mixed-version database writes require
specific testing; an additive schema is not proof of safety.

Before modern writes, rollback can follow the verified additive-migration policy. After modern
snapshots exist, ordinary rollback to an unmodified old server is unsupported. Use a compatible
rollback binary or stop traffic and restore a pre-enable backup under an explicit recovery plan.
An export that drops new members is not a rollback strategy. A diagnostic downgrade tool may be
added separately, but cannot claim to downgrade every definition or all historical revisions.

## 7. Extensions and interchange

### 7.1 Preserve Java and wire compatibility

Keep `CustomExtension.data(): String` for existing callers. Add a structured NonportableExtension
representation with an immutable, defensively copied JSON-object value and lossless JSON number
handling. Avoid exposing a mutable Jackson tree as the public API solely for convenience.

Proposed native wire adds `nonportableExtensions` with object-valued data while retaining legacy
`customExtensions` with string-valued data. The respective Ossie mappings are
`nonportable_extensions` and `custom_extensions`. This separates interchange naming from Java
compatibility; no existing method silently changes its return type.

For initial modern writes, reject simultaneous legacy and modern extension arrays on the same
metadata object. Empty/absent behavior is defined and tested, not normalized unpredictably.
Different objects may remain legacy or modern where the enclosing contract supports both. A modern
export requires every exported legacy extension to be explicitly and successfully converted.

### 7.2 Explicit conversion

A legacy string may convert to modern data only if it parses as a JSON object without trailing
content and without losing values. Retain the old string in historical snapshots. Array, scalar,
null, or invalid JSON payloads remain readable as legacy data but cannot be silently wrapped,
stringified again, or exported as compliant modern data. Return the exact metadata path requiring
author action.

The selected Ossie schema requires an object at data, with JSON-representable nested values; it does
not allow arbitrary top-level JSON values. Preserve nested numbers, arrays, booleans, and nulls
without coercing numbers to strings or passing through lossy floating-point conversions.

### 7.3 Existing Gravitino properties extension

The converter already embeds Gravitino properties through a reserved vendor extension. It currently
uses a JSON string containing an object of string-valued properties. Migrate this mapping explicitly:
legacy export keeps the legacy carrier; modern export uses an object-valued carrier. Preserve the
existing reserved vendor identity and collision checks unless a separate reviewed change is needed.
Import extracts properties using the correct decoder for the selected document contract. A business
extension must not impersonate the reserved carrier. Do not turn arbitrary extension data into
Gravitino properties.

### 7.4 Import/export targets and validation

Reuse existing JSON/YAML import, export, and conversion paths. Documents are already flat and
single-model in the audited converter. There is no evidence here of a supported wrapped document
format; do not promise compatibility with one without fixtures. Reject multi-model input rather than
selecting its first model.

Keep the existing export default legacy during the compatibility period; expose an explicit pinned
modern target. Exporting modern-only content to the legacy default fails with a target-selection
instruction. Never silently remove dataset metrics, sql, or structured extension values. A later
change of export default requires a separate documented compatibility decision.

Imported document version is checked against an explicit revision/shape registry. Both dev labels
are historically mutable; reject unsupported shapes with a path-specific error. Version text is
useful routing information but is not sufficient proof of compatibility. Do not treat the current
converter's nonblank-version behavior as validation of every document carrying that label.

Golden documents validate against the pinned upstream schema. The selected 0.3 Dialect and Vendor
schemas accept arbitrary nonempty strings; their example lists are not enums. Preserve custom values
exactly. The legacy pinned Dialect schema does have an enum, so strict legacy export must diagnose an
unrepresentable custom dialect without renaming it. Keep native validation and target-specific
interchange conformance distinct; do not carry the legacy enum forward into 0.3 validation.

Produce deterministic field/array order where defined, safe YAML scalars, and multiline SQL. Semantic
round trips preserve types and optionality; comments, formatting, and original quote style are not
preserved. Import-with-replacement uses the same contract/revision guards as native replacement.

## 8. Client, MCP, and Web UI behavior

### 8.1 Java and Python clients

Add the new members across APIs, DTOs, builders, and serialization. Modern operations negotiate server
capability and propagate contract declarations; ordinary legacy calls remain usable against legacy
servers. A modern SDK must not equate its own version with the server's capabilities.

Preserve complete definitions and both expression representations through load/replace. Keep existing
constructors and legacy getters wherever possible. Add scoped discovery types and explicit options
rather than changing the meaning of old namespace arrays. Surface server compatibility errors with
an actionable upgrade message.

Test legacy client artifacts independently of the new server's DTOs. Using only the new client with
new fields set to null does not reproduce an old client's unknown-member behavior.

### 8.2 MCP

Preserve dictionary-based definitions and updates. Update tools with optional explicit contract and
scope options, passing them to the REST client. Do not make an existing generic tool assert modern
understanding automatically when an unchanged old caller supplies a replacement dictionary.

Modern tool descriptions must explain model versus dataset metrics, portable sql precedence,
revision and contract requirements, and metadata-only semantics. Scoped responses include dataset
identity and model revision. Existing default discovery remains model-only. Read/write failures must
surface as errors, not empty or partial successful results.

Test dictionary preservation of nested new members and exact JSON numbers, old tool replacement
rejection, modern intentional removal, and capability negotiation. Do not claim Ossie import/export
MCP tools exist if they are not registered; exposing them is a separate integration task, while any
existing native MCP write must obey the common server rules.

### 8.3 Web UI

Extend the existing UI, including:

- Dataset detail sections showing metrics, and unambiguous model/dataset grouping and search.
- Metadata editor targets containing dataset identity for dataset metrics.
- Validation of dataset metrics, local name collisions, sql-only expressions, and structured data.
- Portable SQL display and editing alongside vendor dialects. Show that sql is authoritative when
  the portable dialect entry also exists; editing the latter alone must not imply effective SQL changed.
- Immutable copies of loaded definitions and preservation of unedited members. Keep the existing
  metadata utility's preservation behavior, but do not rely on it as the server's compatibility guard.
- Contract declaration and expectedRevision on complete replacement, with explicit reload/conflict
  behavior and no silent retries that overwrite newer content.
- Historical rendering under the revision's representation, and existing import/export flows with
  explicit target selection and useful conversion errors.

An old deployed UI may continue safe legacy operations. It must receive a clear incompatibility
response when it tries to load/edit a modern definition; it must not display a truncated editable
model. Upgrade the UI before enabling modern writes for its users. New UI must disable unsupported
modern authoring when connected to an old server.

## 9. Acceptance and compatibility matrix

| Scenario | Required result |
|---|---|
| Legacy server, legacy client, legacy model | Existing behavior unchanged |
| New server, released legacy Java/Python client, legacy model | Read, safe updates, and valid replacement succeed |
| New server, legacy client, modern model | Complete load/replacement fails clearly; no silent projection or deletion |
| New server, modern client, legacy model | Lossless read/write without automatic semantic migration |
| Legacy server, modern client, modern write | Client refuses before sending unsupported content |
| Matching revision but missing client contract | Modern-definition replacement rejected atomically |
| Stale revision with modern contract | Concurrency error; no new snapshot or identity changes |
| Modern intentional deletion | Allowed with compatible contract, revision, and normal validation |
| Read legacy retained revision after modern writes | Same historical definition remains readable |
| Publish/replace across representation boundaries | Consistent protection and existing publication semantics |
| Duplicate names across datasets and model | Unambiguous references; dataset-local field collision rejected |
| Scoped discovery with draft and active snapshots | Existing lifecycle and authorization behavior preserved |
| Invalid legacy extension upgrade | Diagnostic error; original data and revision unchanged |
| Modern export/re-import | Dataset scope, expressions, filters, extensions, types, and order preserved |
| Legacy export of modern-only content | Explicit incompatible-target error, no lossy output |
| UI/MCP metadata edit and complete replacement | Untouched fields preserved; common server guards enforced |
| Downgrade after modern persistence | Blocked unless using a verified compatible recovery path |

Required test groups:

1. Native value models and DTOs: defaults, copies, equality, null/empty arrays, scopes, sql/dialect
   precedence, and extension objects.
2. Server: contract parsing, raw unknown-field rejection, every destructive route, atomic failure,
   concurrency races, and unchanged safe update behavior.
3. Storage: upgrade fixtures on each supported backend, per-revision decoding, scoped metric identity
   migration and reconciliation, publication, deletion, and rollback gates.
4. Released Java/Python client integration and frozen pre-change fixtures; add the actual 2.0.0
   release line before declaring that compatibility requirement satisfied.
5. YAML/JSON golden fixtures and pinned-schema validation, plus model-local checks outside the schema.
6. UI unit tests and browser flows; MCP registered-tool integration, not only REST helper tests.
7. A full-snapshot conditional aggregation fixture through the complete metadata lifecycle. This
   proves predicate preservation, not engine execution or automatic partition selection.

## 10. Implementation sequence

| Phase | Deliverable | Completion condition |
|---|---|---|
| 0 | Agree baseline, contract declaration, scoped discovery, extension conversion, and fixtures | Reviewer concerns resolved in this design; no modern writes enabled |
| 1 | Compatible readers, explicit write protection, additive migration | Legacy operations and failure atomicity verified |
| 2 | Dataset metrics, sql, structured extensions across native/server/storage/clients | Complete native lifecycle and historical fixtures pass |
| 3 | Scoped identity/discovery and pinned interchange | Default discovery unchanged; modern semantic round trips verified |
| 4 | MCP and UI adaptation | End-to-end editing, discovery, history, and export tests pass |
| 5 | Controlled enablement and documentation | Mixed-version window closed; compatibility matrix and recovery procedure verified |

Implementation PR boundaries may be smaller than phases, but no public path should accept a new
member before storage and conversion preserve it. A feature gate must not be bypassed by import,
publication, or direct managed operations. Deployment must not enable modern writes solely because
a new UI or SDK is installed.

## 11. Alternatives and remaining community decisions

Rejected shortcuts:

- Only updating the Ossie version string or converter: native APIs and clients still lose metadata.
- Treating expectedRevision as capability negotiation: it detects freshness, not lost members.
- Automatically merging omitted members: it prevents deliberate deletion and can preserve stale data.
- Moving dataset metrics into root metrics or inventing string-qualified names: it erases scope or
  changes existing identity rules.
- Broad global unknown-field preservation as the only fix: released clients cannot be patched by a
  server change, and unknown SQL precedence still requires explicit behavior.
- Automatic bulk migration or transparent downgrade: neither has a generally lossless conversion.

Decisions requested from the community, with recommendations already made above:

1. Confirm the Ossie target after asking about release/stable-tag timing; retain a pinned SHA if none
   is suitable.
2. Confirm the native contract declaration/capability negotiation integration with existing Gravitino
   conventions. Keep replacement safety and old-server detection regardless of the final wire names.
3. Confirm explicit scoped discovery overloads and unchanged legacy defaults, and review metric
   identity migration on all supported databases.
4. Agree parser-backed validation deliverables. If portable semantic validation is incomplete, publish
   that boundary rather than claiming full expression conformance.
5. Confirm release ordering relative to 2.0.0 and the exact released-client/database fixtures required.

## 12. Traceability to review feedback

| Review request | Design response |
|---|---|
| Confirm baseline timing and re-pin rule | Section 2.2; implementation phase 0 |
| Concrete protection for old typed clients | Reproduced evidence in 2.3; server protocol and atomic guards in section 4 |
| Dataset metric discovery and names | Scope identity, explicit discovery, and storage changes in section 5 |
| Historical 0.2 revisions remain readable | Per-revision decoding, no automatic rewrite, and rollout rules in section 6 |
| Java API, wire, and storage extension changes | Sections 3, 6, and 7; explicit object conversion failures |
| MCP and Web UI | Actual transport/editor behavior and concrete changes in section 8 |

## 13. Complete pinned 0.3 format coverage

### 13.1 Definition of complete support

The release gate is support for every field and representation variant in the pinned **core**
Ossie schema in both YAML and JSON, across native create/store/load/replace/export/re-import.
Complete support is not limited to the three highlighted additions. This scope includes representation
of all valid expression forms; it does not claim execution of every expression, optional external
vendor specifications, Ontology support, or arbitrary future 0.3 development snapshots.

The format contract must not be confused with semantic validity: a document can satisfy JSON Schema
but violate model-local reference rules. Native and catalog-dependent checks must report which
validation layer failed. A source that cannot be resolved is preserved and explicitly reported as
unresolved, rather than silently reinterpreted or rejected solely because it is not a table identifier.

| Schema object | Full field/variant coverage | Native mapping and acceptance fixtures |
|---|---|---|
| Document | version, name, description, ai_context, datasets, relationships, metrics, nonportable_extensions | Version registry; model identity/comment; complete definition; flat single-model JSON and YAML |
| Dataset | name, source, primary_key, unique_keys, description, ai_context, fields, metrics, nonportable_extensions | Legacy binding plus sourceText; keys and all optional arrays; source-string and dataset metric fixtures |
| Field | name, expression, dimension, label, description, datatype, ai_context, nonportable_extensions | Every field member retained in DTO/storage/UI; dimension.is_time omitted, empty, true, and false cases |
| Metric, both scopes | name, expression, description, datatype, ai_context, nonportable_extensions | Same value structure, separate placement and scoped identity; no flattening |
| Relationship | name, from, to, from_columns, to_columns, ai_context, nonportable_extensions | Snake/camel mapping, compound keys, array order, and referential checks |
| Expression | sql only; dialects only; both; every dialect entry's dialect/expression | Precedence and preservation tests for fields and both metric scopes |
| AIContext | String or object; instructions, synonyms, examples, arbitrary additional properties | Deep JSON values and exact numbers, unknown nested members, both variants on all supported objects |
| NonportableExtension | vendor_name and object-valued data | Nonempty opaque vendor strings; nested object/array/scalar/null values inside data; no top-level non-object data |
| DataType | String, Integer, Decimal, Float, Boolean, Date, Time, DateTime, DateTimeTz, Opaque | Every value and omission; no invented datatype payload or precision coercion |
| Dialect and Vendor | Arbitrary nonempty strings, not restricted to examples | Unknown vendor/dialect fixtures round-trip exactly |
| Optionality and names | Absent versus present optional values, empty arrays only where permitted, Unicode and punctuation | No accidental null emission; no name truncation or delimiter-based identity collisions |

JSON null is not a substitute for an omitted optional member unless that schema permits null. Native
nullable values must serialize to the correct omission. Enforce required nonempty arrays, key
uniqueness, and the applicable model-local naming rules. Source field/metric collision checks apply
only to the same dataset; do not forbid valid repeated metric names across scopes.

At implementation time, a coverage test enumerates root and $defs property keys and variants from
the vendored pinned schema and checks them against a maintained fixture manifest. Each entry names
its JSON/YAML fixtures, native DTO test, storage test, and UI/MCP expectation. A new or unmapped key
fails the test instead of silently becoming unsupported. Schema updates require manifest review.

### 13.2 Preserve the complete source representation

The pinned source member is a nonempty string described as a physical reference or query. The
existing native NameIdentifier and catalog-backed table lookup cover only a subset. Full-format
support therefore requires an explicit addition, not a promise that all strings can be parsed as
catalog.schema.table.

Recommended native contract-2 fields:

```json
{
  "name": "orders",
  "sourceText": "SELECT amount, dt FROM sales.public.orders"
}
```

Keep Dataset.source()/the existing source DTO for legacy resolved relation bindings. Add
Dataset.sourceText()/withSourceText(String) and Python equivalents. In contract 2, sourceText may
stand alone; its exact text is authoritative for Ossie serialization. The source identifier may
coexist only as an explicitly supplied or safely resolved binding and must agree with sourceText
under the supported identifier grammar. Reject a contradictory pair. Do not guess SQL versus relation
kind using prefix heuristics or create fake table names. Source-only legacy datasets retain their
current required identifier and validation behavior.

Import always preserves the original source text. A resolver can additionally attach a verified
binding for supported relation references without changing the text. Unresolved expressions receive
sourceValidation=UNRESOLVED in response validation metadata, outside the portable definition. Binding
failures, missing source objects, and authorization failures remain distinguishable; a real
permission denial must not be silently turned into an unresolved success. A preserve-only import
must explicitly identify its validation level and must not claim sources were verified.

Catalog-backed validation runs for resolved bindings. Source-based discovery returns verified
bindings only and must document that it is not complete SQL lineage. Do not infer dependencies inside
arbitrary SQL text or let an unresolved source inherit query access. A downstream planner must
resolve and authorize it before execution. SourceText requires contract 2 and snapshot encoding 2;
old readers must not receive source=null as though it were a legacy valid dataset.

### 13.3 Business acceptance versus format acceptance

The average-order-value fixture must survive both metric scopes and retain the same foundational
references. The full-snapshot fixture must retain both aggregate predicates. A consumer integration
fixture must either evaluate the expression correctly using an independently supported planner or
report unsupported semantics; it must never rewrite AGG as SUM. Engine evaluation is not a release
claim for this metadata project. Record latest-successful-snapshot selection as an explicit remaining
business gap, with a governed-view workaround, rather than claiming the 0.3 upgrade solves it.

## 14. Concrete database design

### 14.1 Audited tables and changes

The audited 2.0.0 schema uses semantic_model_meta for identity/current and active pointers,
semantic_model_version_info for complete retained snapshots, and semantic_model_metric_meta for
member IDs. The latter has metric_name as MEDIUMTEXT and indexes by model/deleted_at, but no
name-unique index. Preserve current metric_id and revision keys.

| Table/column | Change | Old data and old-binary behavior |
|---|---|---|
| semantic_model_version_info.definition_encoding | Add SMALLINT NOT NULL DEFAULT 1 | Existing rows and old inserts mean legacy encoding |
| semantic_model_version_info.nonportable_extensions | Add nullable MEDIUMTEXT on MySQL/H2, TEXT on PostgreSQL | NULL for legacy; JSON array for modern model-root extensions |
| semantic_model_version_info.datasets | Existing JSON text column; add metrics, sourceText, nested nonportableExtensions members | No rewrite; legacy decoder remains available |
| semantic_model_version_info.metrics/relationships | Existing JSON text columns; modern expressions/extensions are additive members | Encoding selects supported decoder; no revision renumbering |
| semantic_model_version_info.custom_extensions | Keep existing nullable JSON text | Remains the original string-payload representation, never destructively overwritten on read |
| semantic_model_metric_meta.metric_scope | Add SMALLINT NOT NULL DEFAULT 0 | 0 MODEL for existing/old inserts; 1 DATASET for modern writes |
| semantic_model_metric_meta.dataset_name | Add nullable MEDIUMTEXT on MySQL/H2, TEXT on PostgreSQL | NULL MODEL; nonempty exact dataset name for DATASET |
| semantic_model_metric_meta.idx_smmm_model_scope_live | Add index on semantic_model_id, metric_scope, deleted_at | No text-prefix uniqueness or index-length dependency |
| semantic_model_meta and existing source-index tables | No required structural change for this proposal | Preserve pointers and index only resolved source bindings |

Illustrative MySQL migration; use the repository's target release naming and migration framework
when implementing, not a guessed release number:

```sql
ALTER TABLE semantic_model_version_info
  ADD COLUMN definition_encoding SMALLINT NOT NULL DEFAULT 1,
  ADD COLUMN nonportable_extensions MEDIUMTEXT NULL;

ALTER TABLE semantic_model_metric_meta
  ADD COLUMN metric_scope SMALLINT NOT NULL DEFAULT 0,
  ADD COLUMN dataset_name MEDIUMTEXT NULL;

CREATE INDEX idx_smmm_model_scope_live
  ON semantic_model_metric_meta (semantic_model_id, metric_scope, deleted_at);
```

PostgreSQL uses TEXT and the same smallint defaults. H2 follows its supported MySQL-compatibility
DDL conventions with equivalent text capacity. Supply separate schema and upgrade-script changes
for all three backends. The DDL is illustrative, not a script that has been executed or proven safe
on production-size tables. Capture lock duration, row count, migration progress, and backup/restore
procedures during staging. Migration re-entry uses the existing schema-version mechanism; do not
blindly rerun ALTER statements.

### 14.2 Integrity and transactional rules

Validate encoding in {1,2}, metric_scope in {0,1}, and MODEL/NULL versus DATASET/nonempty-name pairs
in application code on all backends; add compatible database CHECK constraints where the supported
versions enforce them. Empty dataset names are not sentinels. Retain long metric names and exact
Unicode strings. No new UNIQUE index is added over MEDIUMTEXT, no prefix-unique shortcut is allowed,
and a hash must not become the sole equality test.

Use existing model write serialization/version checks, then reconcile an in-memory map keyed by
scope/dataset/name under the model transaction. Compare strings under the documented native naming
rules, not a database collation accident. Model-scoped rows retain their existing IDs. During the
mixed-binary window dataset writes remain disabled; old reconciliations know only model names and
could otherwise retire modern dataset rows. This is an additional reason that additive DDL alone
does not permit mixed-version modern writes.

Root modern extensions use the new column; nested modern extensions remain in their enclosing JSON
snapshot. A snapshot can contain legacy extensions on one object and modern extensions on another,
but the same object cannot contain both forms. Decoder and import/export checks enforce this rule.
Classify encoding 2 if any modern member exists, including sourceText. Persist encoding, all snapshot
members, pointer changes, and member reconciliation atomically. Do not store capability authority in
user-editable properties.

### 14.3 Verification and downgrade

Backfill is structural only: assign legacy defaults without changing definition text or metric IDs.
Check pre/post row counts, revision IDs, publication metadata, payload checksums, dangling IDs, and
scoped-identity invariants. Test migrations from real legacy snapshots on MySQL, PostgreSQL, and H2.
Old readers must never serve encoding-2 snapshots. Schema rollback after new writes is not supported
by dropping columns; section 6.3's compatible-binary or full-backup recovery applies.

## 15. Concrete frontend/backend change map

Paths below are relative to the audited repository; omitted package prefixes are shown explicitly
by module grouping. These are implementation targets, not a claim that the files have been changed.

| Module/files | Required changes | Verification |
|---|---|---|
| api/src/main/java/org/apache/gravitino/semantic/{Dataset,Expression,CustomExtension,SemanticModelCatalog,SemanticModelRevision}.java | Add metrics/sql/sourceText/structured extension APIs and scoped discovery options; retain old signatures; encoding stays private | Value-model tests, public API/source/binary checks |
| common/.../dto/semantic/{DatasetDTO,ExpressionDTO,SemanticModelDefinitionDTO,MetricDTO,FieldDTO,RelationshipDTO,SemanticModelRevisionDTO}.java | Full nested wire support, new structured extension/reference DTOs and requiredContract metadata | JSON mapping and unknown-field/optionality tests |
| common/.../dto/requests/{SemanticModelCreateRequest,SemanticModelUpdateRequest,SemanticModelUpdatesRequest}.java | Carry operation contract context; keep expectedRevision; reject unsupported raw members before lossy conversion | Old request compatibility, modern deletion, invalid/unknown member tests |
| server/.../web/rest/{SemanticModelOperations,SemanticModelMetricOperations,SemanticModelSourceValidator}.java and request mapping | Capability/header handling, protected reads/writes/import/publication, scoped discovery, unresolved source reporting | REST/auth/atomic failure integration |
| core/.../catalog/SemanticModel*Dispatcher.java, managed operations, hook/listener/event layers | Propagate contract context through all entry points; preserve event snapshots; model-local and source validation | Direct Java and REST cannot bypass guards |
| core/.../storage/relational/po/{SemanticModelPO,SemanticModelVersionInfoPO,SemanticModelMetricPO,SemanticModelMetricListingPO}.java | Encoding/column fields, full decoding and DTO conversions, scoped identity | Stored legacy and modern revision fixtures |
| core/.../storage/relational/service/{SemanticModelMetaService,SemanticModelMetricService,SemanticModelSourceService}.java | Tuple reconciliation, scope-aware snapshot selection, unresolved source handling | Draft/active/publication/recreate/concurrency tests |
| core/.../storage/relational/mapper/*SemanticModel* and provider/{base,postgresql}/*SemanticModel* | Insert/select/update new fields, scoped projections, no full load per metric | Backend SQL and query-count checks |
| scripts/{mysql,postgresql,h2}/ schema and upgrade files | DDL from section 14 and migration version integration | Upgrade, new-install, re-entry and recovery tests |
| common/.../semantic/{OssieDocumentConverter,OssieFormat}.java and version/fixture resources | Complete pinned schema mapping, legacy/new registry, properties carrier migration, explicit export targets | Every schema property/variant in manifest; YAML/JSON golden tests |
| clients/client-java semantic catalog operations and DTO converters | Capability-aware requests, lossless models, scoped references, typed compatibility errors | Released old-client/new-server and new-client/old-server matrix |
| clients/client-python/gravitino/{api,dto}/semantic and client/semantic_model_catalog_operations.py | Same members and negotiation, exact JSON values, no unknown-field-loss assumptions | Reproduce old loss; prove new complete round trips |
| mcp-server/mcp_server/{tools/semantic_model.py,client/semantic_model_operation.py,client/plain/plain_rest_client_semantic_model_operation.py} | Explicit contract/scope arguments, source validation messages, preserve dicts and numbers | Registered tools with old/new callers and real REST helpers |
| web-v2/web/src/lib/{utils/semanticModel.js,utils/semanticMetadata.js,api/semanticModels/index.js,store/metalakes/index.js} and relevant store slices | Full validation, sourceText, dataset-aware metadata targets, capabilities and revision propagation | Utility and store concurrency tests |
| web-v2/web/src/app/catalogs/rightContent/{CreateSemanticModelDialog,ImportSemanticModelDialog}.js and entitiesContent/SemanticModel{DetailsPage,Expression,Extensions,Export}.js | Dataset metric UI; portable SQL precedence; structured extensions; source validation status; target export and historical rendering | Browser create/edit/discover/history/export with no member loss |
| docs/open-api/ semantic schemas, docs/client and UI/MCP documentation | Declare all new requests/responses/errors and scope; avoid execution claims | OpenAPI build and examples cross-checked with actual fixtures |

If exact filenames move before implementation, update this map against the chosen main commit. Do
not treat abbreviated paths as newly invented source files. Any new class follows English Javadoc
and normal import/style requirements.

## 16. Epic and implementation PR plan

Use issue #15473 as the Epic/umbrella unless maintainers prefer another project mechanism. Do not
create a second overlapping umbrella merely to obtain an Epic label. Its checklist links the design
and implementation PRs. The design PR links back to the umbrella; implementation tracking is updated as PRs are opened.

The default plan is **one design PR and three implementation PRs**. Group code by a usable,
verifiable delivery boundary rather than creating a PR for each module or test category. Upgrade
guides, tests, and enablement checks belong to the implementation they qualify; they are not
standalone PRs solely to increase granularity.

| PR | Cohesive scope and concrete outcome | Depends on | Required exit checks |
|---|---|---|---|
| D0: technical design | This design, baseline/format inventory, compatibility protocol, database migration, and acceptance decisions | None | Community agreement on the recommendation and reviewer concerns |
| P1: complete native backend and compatibility foundation | Native values and DTOs for all pinned core members, server capability/contract guards, complete lifecycle, snapshot and scoped-identity DDL/mappers, historical readers, Java/Python SDK support; modern writes disabled | D0 | API compatibility; real old/new client matrix; MySQL/PostgreSQL/H2 install/upgrade and history/publication; atomic rejection and no-loss native round trips |
| P2: scoped discovery and complete Ossie interchange | Scope-aware identity/discovery queries and client options, all pinned JSON/YAML formats, explicit legacy/modern export targets, properties carrier conversion and full coverage fixtures | P1 | Old discovery defaults unchanged; same-name scopes/auth; every schema property/variant covered; semantic round trips and precise conversion failures |
| P3: UI/MCP, upgrade delivery, and controlled enablement | Full UI authoring/display/history/import/export, registered MCP tools, capability negotiation, browser/tool tests, upgrade/recovery documentation and final feature-gate checks | P1, P2 | All design acceptance requirements verified; frontend/backend combinations tested; no unsupported mixed-node modern writes; tested recovery procedure |

Each implementation PR must build and pass its applicable tests independently against main. Keep
regression and migration fixtures with the introducing implementation. P1 is intentionally an
end-to-end backend change: splitting its value model, decoder, and write guard into separately
exposed features would create loss windows. P2 completes the external discovery/interchange contract;
P3 makes the capability safely usable through existing user/agent entry points.

The PR checklist may use internal commits or subtasks for values, storage, SDKs, and tests without
turning each subtask into another public PR. Modern writes remain disabled until all three
implementation PRs and release checks are complete. Gate enablement is an operational/release decision,
not a fourth implementation PR by default. Upstream review may identify one genuinely oversized
boundary; reassess with the actual diff and an explicit reason rather than pre-planning many more
PRs. Development branches can be stacked, but review descriptions must state dependencies and keep
unrelated prerequisite diffs out of the presented change.

Community workflow: use repository Issue/PR templates, concise problem/behavior descriptions,
English documentation and Javadoc, normal Java imports, Spotless/checkstyle, and focused unit tests
for every logic change. Run the applicable Java/Python/UI/MCP suites and all-backend storage tests.
Changes under docs/open-api require `./gradlew :docs:build`. Docker integration tests follow the
repository tag and Gradle flags. Preserve the supported connector/runtime matrix of the community
target branch; do not introduce a new parser or JSON runtime that forces unrelated connector upgrades.

## 17. Final design review gates

| Acceptance principle | Blocking evidence before implementation enablement |
|---|---|
| Complete Ossie 0.3 formats | Section 13 manifest covers every pinned root/$defs property and variant in JSON and YAML; sourceText and arbitrary dialects/vendors included |
| Actual business pain | Reusable foundational/composed metric and snapshot-predicate fixtures survive the complete lifecycle; remaining dynamic snapshot gap explicit |
| Community conventions | Existing lifecycle and APIs extended; separate small PRs; documented validation boundary; repository checks and templates followed |
| Reviewer requirements | Section 12 traceability plus Ossie release inquiry and actual 2.0.0 artifact tests; no assumed release schedule |
| Frontend/backend and database compatibility | Sections 4, 8, 14, 15, and released-client test matrix, including UI/MCP and old writer defaults |
| Upgrade | Feature disabled until all readers are compatible; staged DDL and identity migration verified; backup/rollback gates exercised |
| Epic PR planning | Section 16 checklist, dependencies, per-PR test gates, and final enablement gate |

Design review does not assert these gates have passed. The current evidence consists of source audit,
the small compatibility experiments in section 2.3, and validation of document examples. Executable
implementation, migration load testing, released-2.0.0 compatibility, live browser tests, and Ossie
community timing confirmation remain future deliverables assigned to P1, P2, and P3 as specified above.

## References

- [Feature proposal and reviewer feedback](https://github.com/apache/gravitino/issues/15473).
- [Existing Semantic Model design at the audited baseline](https://github.com/apache/gravitino/blob/d44140c38146abaf960d851ae66d265f216aa601/design-docs/gravitino-semantic-model-design.md).
- [Pinned Ossie specification](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/spec.md).
- [Pinned Ossie expression language](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/expression_language.md).
- [Pinned Ossie JSON Schema](https://github.com/apache/ossie/blob/4366ddaeb96f95908c19254aef1eaa9a73ebdc46/core-spec/ossie-schema.json).
- [Related Semantic Model umbrella](https://github.com/apache/gravitino/issues/12209).
- [Related semantic query planning](https://github.com/apache/gravitino/issues/14308).
