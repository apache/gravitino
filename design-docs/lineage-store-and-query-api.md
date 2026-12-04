<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements. See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership. The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License. You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied. See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Design of Lineage Store and Query API in Gravitino

## Background

Gravitino validates and authorizes OpenLineage events received at `POST /api/lineage`.
`LineageService` passes accepted events through the configured processor and dispatches them to
asynchronous sinks. The default processor passes events through, and the built-in sinks log or
forward them over HTTP. An accepted request does not acknowledge durable storage.

The engine plugins can send lineage over their own transports. For example, the
[Flink plugin](https://github.com/apache/gravitino/blob/main/docs/lineage/gravitino-flink-lineage.md) can publish directly to Kafka, bypassing
Gravitino's HTTP endpoint. Building a graph from HTTP requests alone would miss those events and
could silently understate downstream impact. Checkpoint traffic can also scale independently of
Gravitino's metadata workload.

This design lets users ask which datasets read or write a table, view, fileset, topic or model
through the Gravitino API. An external backend owns event ingestion, graph storage and retention.
Gravitino resolves graph nodes against its metadata, applies access checks and handles metadata
renames and drops in the query view.

Related discussions: [#12835](https://github.com/apache/gravitino/discussions/12835) and
[#10850](https://github.com/apache/gravitino/discussions/10850).

## Goals and scope

- Serve bounded upstream and downstream dataset lineage through an opt-in read adapter.
- Apply Gravitino authorization to every dataset in the graph and support renames and drops made
  through Gravitino, even when the backend cannot change its dataset keys.
- Report coverage explicitly so callers can distinguish a covered empty result, a result with
  incomplete or unknown coverage, and an unavailable backend.
- Leave `POST /api/lineage`, the existing sinks and their default configuration unchanged.
  Backend storage and lifecycle state use their own deployment and resources. The core
  `schema-2.0.0` and upgrade scripts, `EntityStore` and its connection pool are outside this design.
- Start with dataset-level lineage and the REST API. Column and run history, native write support,
  client and MCP bindings, and a graph UI are follow-ups. Server-side lineage inference and
  blocking metadata changes based on observed lineage are out of scope.

## Proposal

### Backend and SPI

Configure a read adapter independently of `gravitino.lineage.sinks`. The proposed server settings
are `gravitino.lineage.query.storeClass` (unset by default), backend-specific settings under
`gravitino.lineage.query.store.*`, and `gravitino.lineage.query.maxDepth` and
`gravitino.lineage.query.maxNodes` (defaults 10 and 1,000). Each metalake is bound to an explicit
backend scope and producer inventory. The adapter uses a service identity with access to that
scope.

An adapter can read from an external OpenLineage system, such as Marquez, while the system
continues receiving events through its existing ingestion path. The first implementation should
validate one adapter against the following contract, including how it signals unknown coverage.

| Interface | Operations | Responsibility |
|-----------|------------|----------------|
| `LineageStore` | `neighbors(metalake, frontier, direction, limit, cursor)` | Read one dataset hop per frontier member, with an optional job on each relationship. Return a bounded page, a continuation cursor when applicable, and coverage for that lookup, including empty and final pages. |
| `LineageWriter` (optional follow-up) | `record(metalake, event)` | Acknowledge durable processing of an OpenLineage event under the streaming policy below. Deployments with their own ingestion path have no writer in Gravitino. |

A one-hop relationship has an input and output dataset. A backend that provides job information
must associate both sides with evidence of the same run or an equivalent recorded dependency.
Combining unrelated inputs and outputs from separate runs of a job can create false edges. Job
information is optional so adapters can also read backends that store direct dataset relationships.
The adapter must provide stable keys for paging and deduplication within a query. It owns graph
storage, indexes and retention. Retention and replay are backend operations outside the read SPI.

The backend performs adjacency lookups. The lineage module issues bounded breadth-first queries
only to assemble the API response and apply Gravitino policy. It keeps visited sets (per direction
for `both`), checks the depth, node and work limits, and applies a request deadline. A separate
frontier for each direction prevents an upstream hop followed by a downstream hop from being
returned as downstream of the root. Backend cursors are internal to the request.

### Dataset identity and lifecycle

Scope each dataset by metalake. Producers that emit Gravitino identifiers use the dataset
namespace for the metalake and the name for the qualified object path. The adapter maps those
identifiers to the Gravitino object type and name using the existing dataset conventions. Mapping
foreign producer identifiers is a separate concern tracked in #10850. Preserve unmapped keys
internally so they can connect graph paths. The adapter must distinguish an out-of-scope record
from an in-scope record that cannot be mapped to a Gravitino object.

Gravitino owns a lifecycle resolver above the reader. It uses successful metadata operations to
maintain aliases from backend keys to the current object and tombstones for dropped objects. The
resolver queries old and current keys after a rename and coalesces their results under the
current object. Renames and drops of a catalog or schema apply to its descendants. Dropping a
metalake removes its query binding and retires its aliases, without deleting another system's
event history.

Aliases and tombstones must be durable and shared by Gravitino instances. Their persistence
belongs to the configured lineage integration outside the core schema, and is separate from event
ingestion. The reader requires no rename or delete operation on the external graph. The lifecycle
implementation must make updates idempotent and recover from missed notifications, using an
authoritative history or a durable change feed. In-memory event listener delivery alone cannot
provide that guarantee. A deployment that cannot verify lifecycle state for the queried scope
must fail closed with `503` until the state is reconciled.

Reusing a name starts a new object generation. Bind an edge to the old or new generation only
when its backend identity or provenance establishes which generation it belongs to. An ambiguous
relationship is omitted and the result is marked `PARTIAL`. This prevents lineage for a dropped
object from being attached to its replacement. Direct changes in an underlying catalog are
outside the lifecycle guarantee unless the catalog integration can reconcile them.

### REST API

#### GET /api/metalakes/{metalake}/objects/{type}/{fullName}/lineage

| Parameter | Location | Description |
|-----------|----------|-------------|
| `type` | path | `table`, `view`, `fileset`, `topic` or `model` |
| `fullName` | path | Object name within the metalake, for example `sales.public.orders` |
| `direction` | query | `upstream`, `downstream` or `both`. Default `both`. |
| `depth` | query | Number of dataset hops. Default 3, range 1 through the configured maximum. A dataset-to-job-to-dataset relationship counts as one hop. |

Example `200 OK` response:

```json
{
  "code": 0,
  "lineage": {
    "root": "n1",
    "nodes": [
      {"id": "n1", "kind": "DATASET", "type": "TABLE", "name": "sales.public.orders"},
      {"id": "n2", "kind": "JOB", "masked": true},
      {"id": "n3", "kind": "DATASET", "masked": true}
    ],
    "edges": [
      {"from": "n1", "to": "n2"},
      {"from": "n2", "to": "n3"}
    ],
    "coverage": "PARTIAL",
    "truncated": false
  }
}
```

If the backend has no job for an observed relationship, return a direct dataset edge. When a job
is present, use a job node scoped to the relationship so rendering the graph cannot combine
unrelated input and output pairs that share the same job name.

| Coverage | Meaning |
|----------|---------|
| `COMPLETE` | The backend can attest that all expected producer paths for the queried scope are covered, caught up and within its retained history, and Gravitino did not omit ambiguous relationships. |
| `PARTIAL` | A known gap affects the queried scope, such as a missing Kafka route, ingestion lag, or an ambiguous dataset generation. |
| `UNKNOWN` | The adapter cannot establish coverage, for example when it can read the graph but has no reliable inventory or ingestion watermarks. |

Coverage describes observed lineage for the configured scope and retained history. It cannot
establish whether an engine emitted every real dependency. The adapter reports coverage per
lookup. Gravitino reports `PARTIAL` if any lookup has a known gap, otherwise `UNKNOWN` if any
lookup lacks evidence, and `COMPLETE` only when every lookup can attest coverage. A root-only
response with `COMPLETE` means no dependencies were observed in that scope. With `PARTIAL` or
`UNKNOWN`, the same graph does not establish that the dataset has no dependencies.
`truncated` separately indicates that a traversal limit prevented exploring all requested hops.
Depth itself defines the requested scope.

Return `400` for invalid query parameters or an unsupported object type, the standard `403` for
an unauthorized root, `501` if no reader is configured for the metalake, and `503` if the backend
cannot serve the request or lifecycle state cannot be verified. Backend errors must never produce
an empty successful response.

### Authorization on read

Check the root with the existing load authorization for its object type before querying the
backend. Apply the same load check to every resolved dataset against its current identity.
Unresolved or dropped datasets can be named only for the metalake owner. Continue through masked
datasets within the same bounds so callers can see downstream objects they are authorized to
load. This exposes the existence of intermediate dependencies, a deliberate trade-off for
impact analysis.

Masked nodes carry only a response-local ID, kind and `masked` flag. Edges carry only
response-local endpoints. A job can be named only if it has at least one adjacent dataset in
the response and every adjacent dataset shown for that job is visible to the caller. This
avoids using a job name as a substitute for the name of a masked dataset. An adapter unable
to attest that the job label is safe to expose should omit it. Coverage signals contain no
producer names or dataset identifiers.

### Ingestion and streaming policy

Operators route every producer they intend to cover to the backend, including Flink jobs using
Kafka and jobs using HTTP. A backend can consume directly from a durable transport or an
equivalent durable receiver. The existing Gravitino HTTP forwarder can still be used where
best-effort delivery is acceptable. A forwarder with no end-to-end acknowledgement or gap
tracking cannot claim complete coverage on its own.

If a follow-up supplies an optional writer, it must apply this policy:

1. **Record relationships from `START` when the event contains both inputs and outputs.** This
   makes a long-running Flink job visible when `openlineage.flink.disableCheckpointTracking=true`.
   Treat these as reported dependencies, with no implication that the job completed or committed
   output. If `START` lacks relationship data, wait for an event carrying that evidence.
2. **Use `RUNNING` and terminal events to add newly reported relationships.** `COMPLETE` can
   provide edges omitted at startup. Failure and abort do not certify output, erase earlier
   observations or imply a successfully completed data flow. Keep run state separate from graph
   presence if the writer tracks it.
3. **Deduplicate checkpoint traffic.** Key relationships by metalake, job namespace and name, run
   ID, and the normalized input and output dataset keys. Persist new relationships promptly.
   Repeated `RUNNING` observations of the same relationship may advance freshness at most once
   per configured refresh interval, using the maximum event timestamp. An unchanged replay
   cannot advance freshness. Serialize or atomically compare and update deduplication state and
   graph changes so concurrent consumers and retries converge. Choose a refresh interval below
   the retention window. Retain deduplication state for the replay horizon. Keep relationships
   for active runs exempt from age-based expiration until a terminal event or an authoritative
   engine status confirms the run has ended. If the backend cannot verify the status of a run
   beyond its configured retention window, coverage is unknown for the affected scope unless
   it can establish a known gap.
4. **Acknowledge after durable processing.** Consume from a replayable source and commit its
   offset only after the graph and deduplication changes are durable. Retry transient failures.
   Unrecoverable events need a replayable quarantine and a coverage signal. An in-memory queue
   followed by logging and dropping failed writes cannot provide that contract.

These write rules belong to an optional writer or the corresponding external ingestion
integration. The read adapter reports the coverage it can verify from the deployed pipeline.

## Task breakdown

### Phase 1: Dataset-level query

- [ ] Define the read SPI with coverage and bounded paging, and validate it against one external
      backend with an independent ingestion path.
- [ ] Implement bounded traversal, read authorization and masking in the lineage module. Cover
      cycles, both directions, masked intermediates, covered empty results, incomplete coverage,
      truncation and backend failure.
- [ ] Implement the lifecycle resolver and validate recovery from missed notifications, parent
      renames and drops, and drop followed by recreation under the same name.
- [ ] Add the REST endpoint and OpenAPI documentation. Verify a Kafka-fed Flink `START` can be
      queried through the chosen backend with checkpoints disabled when the event has both
      sides of the relationship. Verify that a missing route does not look like covered emptiness.

### Follow-ups

- [ ] Evaluate a writable integration only after validating durable delivery, replay, repeated
      checkpoints, late relationship data and retention for long-running jobs.
- [ ] Design column-level lineage, including transformation semantics and column rename/drop.
- [ ] Add Java, Python and MCP bindings once the REST contract is stable.
