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
Gravitino resolves graph nodes against current metadata and applies access checks.

Related discussions: [#12835](https://github.com/apache/gravitino/discussions/12835) and
[#10850](https://github.com/apache/gravitino/discussions/10850).

## Goals and scope

- Serve bounded upstream and downstream dataset lineage through an opt-in read adapter.
- Apply Gravitino authorization to every resolved dataset in the graph using current metadata.
  Reconnecting lineage across renames and tracking drops and name reuse are follow-ups.
- Report coverage explicitly so callers can distinguish a covered empty result, a result with
  incomplete or unknown coverage, and an unavailable backend.
- Leave `POST /api/lineage`, the existing sinks and their default configuration unchanged.
  Backend storage uses its own deployment and resources. The core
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

Marquez is the Phase 1 reference backend. It receives events through its own ingestion path.
A deployment with Kafka producers provides the Kafka-to-Marquez ingestion route independently
of Gravitino.

| Interface | Operations | Responsibility |
|-----------|------------|----------------|
| `LineageStore` | `neighbors(metalake, dataset, direction, budget)` | Read one dataset hop from a dataset, with an optional job on each relationship. Return bounded results, lookup coverage and whether the adapter stopped at a work limit. |
| `LineageWriter` (optional follow-up) | `record(metalake, event)` | Acknowledge durable processing of an OpenLineage event under the streaming policy below. Deployments with their own ingestion path have no writer in Gravitino. |

A one-hop relationship has an input and output dataset. A backend that provides job information
must associate both sides with evidence of the same run or an equivalent recorded dependency.
Combining unrelated inputs and outputs from separate runs of a job can create false edges. Job
information is optional so adapters can also read backends that store direct dataset relationships.
The adapter must provide stable keys for deduplication within a query. Paging within a backend
is an adapter detail. Graph storage, retention and replay are backend operations.

The backend performs adjacency lookups. The lineage module issues bounded breadth-first queries
only to assemble the API response and apply Gravitino policy. It keeps visited sets (per direction
for `both`), checks the depth, node and work limits, and applies a request deadline. A separate
frontier for each direction prevents an upstream hop followed by a downstream hop from being
returned as downstream of the root.

#### Marquez adapter

Use the [Marquez lineage API](https://github.com/MarquezProject/marquez/blob/main/spec/openapi.yml)
at the smallest depth that returns jobs adjacent to the requested dataset. Treat those jobs as
candidates. For each candidate, use the
[job runs API](https://github.com/MarquezProject/marquez/blob/main/docs/docs/api/get-runs.api.mdx)
with its own limit and offset, and match input and output dataset versions within the same
run. Emit only pairs containing the requested dataset on the side required by the direction.
If a run lacks either side, the adapter has no evidence of a relationship from that run.

The lineage endpoint takes a node ID and depth. It has no cursor, page size or ingestion
watermark. The adapter enforces an HTTP response-size cap and a shared work budget across graph
lookups and run pages. Discard any oversized response and
return previously verified relationships with `truncated: true` when a cap prevents further
work. A timeout, invalid response or other backend failure returns `503`. The
reference adapter reports `UNKNOWN` even for successful empty lookups, including when it has
exhausted all candidate pages. Marquez cannot attest through these endpoints that it discovered
every relevant job, received every producer's events or caught up with ingestion.

The implementation must verify the selected Marquez release exposes run-level inputs and
outputs for a Flink 2 run that has emitted only `START`. This is an acceptance check for
showing running Flink jobs. The adapter only serves relationships supported by the run data
it actually receives.

### Dataset identity and lifecycle

Scope each dataset by metalake. Producers that emit Gravitino identifiers use the dataset
namespace for the metalake and the name for the qualified object path. Resolve backend keys
against current Gravitino metadata by namespace, type and qualified name. Mapping foreign
producer identifiers is tracked in #10850. Exclude out-of-scope records before traversal.
Unresolved in-scope keys can remain masked intermediates.

Phase 1 has no alias or tombstone store and does not subscribe to lifecycle events. After a
rename, lineage recorded under the old name does not follow the object. A dropped object's key
no longer resolves. A key previously used by a different object cannot be distinguished from
the current object by name alone. Enable the Marquez adapter only for scopes that reserve
retired dataset names until the backend has removed the old relationships, or use a fresh
backend scope before reusing those names. Current load authorization checks apply to the
current object. The name reservation prevents those checks from exposing the history of an
earlier object under the same key.

A follow-up can put aliases and tombstones in a shared, durable store owned by the lineage
integration, outside the Gravitino core schema and connection pool. All Gravitino nodes use
the same store. Apply changes idempotently in authoritative metadata revision order per
metalake, carrying object generation through rename chains and giving each recreation a new
generation. The change feed must be durable and replayable. The in-process listener bus
cannot establish revision order across nodes or recover missed updates. If the shared store
is unavailable or behind the authoritative revision, return `503` for the affected scope
on every node while lifecycle-aware resolution is enabled. Phase 1 has no dependency on
that store or its availability.

### REST API

#### GET /api/metalakes/{metalake}/objects/{type}/{fullName}/lineage

| Parameter | Location | Description |
|-----------|----------|-------------|
| `type` | path | `table`, `view`, `fileset`, `topic` or `model` |
| `fullName` | path | Object name within the metalake, for example `sales.public.orders` |
| `direction` | query | `upstream`, `downstream` or `both`. Default `both`. |
| `depth` | query | Number of dataset hops. Default 3, range 1 through the configured maximum. A dataset-to-job-to-dataset relationship counts as one hop. |

Example `200 OK` response from an adapter that has detected a coverage gap:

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
Depth defines the requested scope. When truncated, coverage describes only the work completed.

Return `400` for invalid query parameters or an unsupported object type, the standard `403` for
an unauthorized root, `501` if no reader is configured for the metalake, and `503` if the backend
cannot serve the request. Backend errors must never produce
an empty successful response.

### Authorization on read

Check the root with the existing load authorization for its object type before querying the
backend. Apply the same load check to every resolved dataset against its current identity.
In Phase 1 unresolved datasets are always masked, including keys for renamed or dropped objects.
Continue through masked datasets within the same bounds so callers can see objects they can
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

| Gravitino Flink plugin | Events that carry datasets | Consequence |
|------------------------|----------------------------|-------------|
| Flink 2 (FLIP-314) | Only `START`, built from the job's lineage graph. Checkpoint `RUNNING` and terminal `COMPLETE`, `FAIL` and `ABORT` carry job and run information only. | Record edges from `START`. If it lacks either side, later events from that run cannot fill the gap. A known missing relationship makes coverage `PARTIAL` for the affected scope. Dataset deduplication does not apply to checkpoint events. |
| Flink 1 | `START` and `RUNNING` can carry inputs and outputs. | A later `RUNNING` can add relationships omitted at startup. Deduplicate repeated observations. |

If a follow-up supplies an optional writer, it must apply this policy:

1. **Record relationships whenever an event supplies both sides.** For Flink 2 this makes
   `START` essential, including with `openlineage.flink.disableCheckpointTracking=true`.
   For other producers a later event may provide evidence if that producer emits datasets
   there. Treat these relationships as observed lineage. Terminal events update run status.
2. **Deduplicate events carrying relationships.** Key relationships by metalake, job namespace
   and name, run ID, and normalized input and output dataset keys. Persist new relationships
   promptly. Repeated observations may advance freshness at most once per configured refresh
   interval, using the maximum event timestamp. Keep heartbeat state separately and coalesce
   updates, including Flink 2's dataset-free checkpoints. Replaying an unchanged event never
   renews graph freshness or the run's idle timer. Use atomic updates for retries and
   concurrent consumers, and retain deduplication state for the replay horizon.
3. **Expire stale active runs.** An active run protects its relationships from age-based
   expiration only until a terminal event or a finite, configurable idle TTL measured from
   its last non-replayed activity. At the TTL, renew the protection only if an authoritative
   engine status check confirms it is still running. Otherwise reclaim its active state
   and let normal relationship retention apply. This includes a JobManager crash or
   cluster teardown with no terminal event. A healthy run without checkpoints also reaches
   the TTL if status checks are unavailable. If this prevents the backend from establishing
   coverage, report `UNKNOWN`, or `PARTIAL` when the backend can identify a gap.
4. **Acknowledge after durable processing.** Consume from a replayable source and commit its
   offset only after graph and deduplication changes are durable. Retry transient failures.
   Quarantine unrecoverable events for replay and signal the coverage gap.

These write rules belong to an optional writer or the corresponding external ingestion
integration. The read adapter reports the coverage it can verify from the deployed pipeline.

## Task breakdown

### Phase 1: Dataset-level query

- [ ] Implement the Marquez reader with bounded work, same-run evidence and `UNKNOWN` coverage.
      Verify pagination of candidate job runs, high fan-out truncation and backend errors.
- [ ] Implement bounded traversal and current-metadata authorization in the lineage module.
      Cover cycles, both directions, masked intermediates, and a renamed or dropped key that
      no longer resolves. Verify the API distinguishes uncovered emptiness from covered
      emptiness using a test adapter that can attest coverage.
- [ ] Add the REST endpoint and OpenAPI documentation. Validate whether a Kafka-fed Flink 2
      `START` with inputs and outputs is queryable in the selected Marquez release before
      claiming support for checkpoint-disabled runs.

### Follow-ups

- [ ] Design lifecycle-aware resolution and verify shared-store ordering across nodes,
      recovery after missed changes, and a drop followed by recreation under the same name.
- [ ] Validate an optional writer against Flink 1 and Flink 2 event sequences, replay,
      checkpoint deduplication, idle expiry after silent failure, and status-based renewal.
- [ ] Design column-level lineage, including transformation semantics and column rename/drop.
- [ ] Add Java, Python and MCP bindings once the REST contract is stable.
