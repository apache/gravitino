---
title: "Business Glossary"
slug: /business-glossary
keyword: "business glossary, glossary term, metadata governance, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Business glossary

A glossary term gives a business concept a shared definition within one metalake. For example,
**Order amount** can mean the value of an order before discounts, expressed in the order currency.
A field can implement that definition, and a metric can use it. Readers and AI tools can follow
those bindings in either direction, or pair a term with longer explanations in
[Knowledge Base Articles](./knowledge-base-articles.md).

## Glossary term model

A glossary term belongs to one metalake and one governing [Domain](./domains.md). Its snapshot
exposes these core components:

| Component                             | Purpose                                                                                                                                                     |
|---------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `name` and `synonyms`                 | Unique case-insensitive term name (after trimming and collapsing whitespace) plus optional synonyms that may be shared across terms.                        |
| `definition` and `status`             | Business description and lifecycle status (`DRAFT`, `APPROVED`, or `DEPRECATED`).                                                                           |
| `domains`                             | Governing domain membership used for discovery and domain-scoped authorization (defaults to `General`).                                                     |
| `broader`, `narrower`, and `related`  | Acyclic hierarchy (`broader` with derived inverse `narrower`, up to 20 links deep) and symmetric `related` links between terms outside the same chain.      |
| `contains` and `replacedBy`           | Optional directional whole-to-part (`contains`) and predecessor-to-successor (`replacedBy`) relationships preserved in term snapshots.                      |
| `links`, `properties`, `sourceRef`    | External reference links, string properties, and an optional unique external system identifier.                                                             |
| `publication` and `revisionToken`     | Business revision metadata (`revisionId`, `publishedRevisionId`, `candidateRevisionId`) and an optimistic-concurrency token for conditional updates.        |
| `IMPLEMENTED_BY` and `USED_BY`        | Bindings connecting a term to metadata assets (catalogs, schemas, tables, views, columns, filesets, topics, models) and semantic model metrics.             |

## Create and publish a term

The examples call the REST API using `curl` or Python (`httpx`) under the default
immediate-publication policy. Set `GRAVITINO_URI` to the server address, `METALAKE` to an existing
test metalake, and `GRAVITINO_USER` to its owner for this simple-auth example. Use a metalake where
the example term names are available. The walkthrough uses a published `Retail` subdomain of
`Sales`, table column `dw.s.orders.amount`, and metric `volume` in semantic model `dw.s.metrics`.
Substitute your own domain and objects when running it. See
[managing domains](./manage-domains-in-gravitino.md).

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
export GRAVITINO_URI="http://localhost:8090"
export METALAKE="test"
export GRAVITINO_USER="admin"
export API="${GRAVITINO_URI%/}/api/metalakes/${METALAKE}"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> import os
>>> from urllib.parse import quote
>>> import httpx
>>> server = os.environ["GRAVITINO_URI"].rstrip("/")
>>> lake = quote(os.environ["METALAKE"], safe="")
>>> api = f"{server}/api/metalakes/{lake}"
>>> auth = (os.environ["GRAVITINO_USER"], "dummy")
>>> def request(method, path, **kwargs):
...     response = httpx.request(method, f"{api}/{path}", auth=auth, **kwargs)
...     return response.raise_for_status().json()
```

</TabItem>
</Tabs>

Create a broader term, then save a draft with a definition, synonym, and domain. A term can have
several broader terms. The server derives the inverse `narrower` relation. Use `related` for a
symmetric association between terms outside the same ancestor chain. The server rejects cycles
and hierarchy paths longer than 20 links. A hierarchy read follows only visible terms that match
the requested status. A hidden or filtered term stops traversal along that path.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X POST \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"name":"Sales measure"}' \
  "${API}/terms"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X POST \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Order amount",
    "definition": "Value of an order before discounts, in the order currency.",
    "status": "DRAFT",
    "synonyms": ["order value"],
    "broader": ["Sales measure"],
    "domains": ["Retail"]
  }' \
  "${API}/terms"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> parent = request("POST", "terms", json={"name": "Sales measure"})["term"]
>>> draft = request("POST", "terms", json={
...     "name": "Order amount",
...     "definition": "Value of an order before discounts, in the order currency.",
...     "status": "DRAFT",
...     "synonyms": ["order value"],
...     "broader": [parent["name"]],
...     "domains": ["Retail"],
... })["term"]
>>> draft["name"], draft["status"], draft["domains"]
('Order amount', 'DRAFT', ['Retail'])
```

</TabItem>
</Tabs>

Names are unique in the metalake after trimming, collapsing whitespace and ignoring case. A name
cannot also be a synonym. Several terms can share a synonym, so a lookup can return multiple
definitions. A term can also carry links, string properties, and an optional unique `sourceRef` for
its identity in an external system.

Create and edit responses include `term.publication`. Its `revisionId` identifies the returned
business revision, and `publishedRevisionId` and `candidateRevisionId` identify the current
published and pending revisions. Under an approval policy, a saved draft has state `DRAFT` and a
submitted candidate has state `SUBMITTED`. Both have term status `DRAFT`. Clients that only read the
legacy fields can fetch the term after writing to see the published definition, if one exists.
Use `revisionToken` for conditional edits. While a rename awaits approval, edit a published
term by its live name. For a term awaiting first publication, use its current candidate name.

With the default policy, omitting `status` creates an `APPROVED` term immediately. Use `DRAFT`
while writing and `DEPRECATED` to keep a retired definition available to human readers. Glossary
MCP tools expose only readable `APPROVED` terms. To publish this draft, send its last
`revisionToken` with the edit. If the term has changed, the server returns HTTP 409. Reload it,
compare the changes, and apply the edit to the new revision if it still makes sense.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
# Replace <DRAFT_REVISION_TOKEN> with term.revisionToken from the create response
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X PUT \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "expectedRevision": "<DRAFT_REVISION_TOKEN>",
    "updates": [{"@type": "setStatus", "status": "APPROVED"}]
  }' \
  "${API}/terms/Order%20amount"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount/hierarchy?direction=BROADER"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> path = "terms/" + quote(draft["name"], safe="")
>>> approved = request("PUT", path, json={
...     "expectedRevision": draft["revisionToken"],
...     "updates": [{"@type": "setStatus", "status": "APPROVED"}],
... })["term"]
>>> approved["name"], approved["status"]
('Order amount', 'APPROVED')
>>> ancestors = request("GET", path + "/hierarchy", params={"direction": "BROADER"})
>>> [t["name"] for t in ancestors["terms"]]
['Sales measure']
```

</TabItem>
</Tabs>

To read the term as it was first saved, list its business revisions by its current name and
fetch the revision you need. The list is newest first. Pass the last returned ID as
`beforeRevisionId` to continue. Both requests apply the caller's current permissions.

A revision shows the relationship names saved with it. With authorization or a term visibility
filter enabled, only endpoints that still exist and are visible to the caller appear. Reusing a
deleted endpoint's name does not restore that link. With authorization disabled and no visibility
filter, saved names remain visible after deletion. Older revisions that lack saved names show the
current name of a surviving endpoint and omit deleted endpoints.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount/revisions?limit=2"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount/revisions/1"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> page = request("GET", path + "/revisions", params={"limit": 2})
>>> page["revisions"]
[2, 1]
>>> request("GET", path + "/revisions/1")["term"]["status"]
'DRAFT'
```

</TabItem>
</Tabs>

Here the old draft token is already stale. The rejected edit leaves the published definition intact.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
# Reusing the stale draft revisionToken returns HTTP 409 TermVersionConflictException
curl -i -u "${GRAVITINO_USER}:dummy" -X PUT \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "expectedRevision": "<DRAFT_REVISION_TOKEN>",
    "updates": [{"@type": "updateDefinition", "newDefinition": "Includes discounts."}]
  }' \
  "${API}/terms/Order%20amount"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> try:
...     request("PUT", path, json={
...         "expectedRevision": draft["revisionToken"],
...         "updates": [{"@type": "updateDefinition", "newDefinition": "Includes discounts."}],
...     })
... except httpx.HTTPStatusError as error:
...     print(error.response.status_code, error.response.json()["type"])
409 TermVersionConflictException
>>> request("GET", path)["term"]["definition"]
'Value of an order before discounts, in the order currency.'
```

</TabItem>
</Tabs>

## Bind the definition to data

A column that stores the order amount **implements** the term. A metric that aggregates that
amount **uses** it. Attach the term from each target. Send `termsToRemove` on the same endpoint to
unbind it. A request containing both additions and removals takes effect atomically.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X POST \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"termsToAdd":["Order amount"]}' \
  "${API}/objects/column/dw.s.orders.amount/terms"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X POST \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"termsToAdd":["Order amount"]}' \
  "${API}/objects/semantic_model/dw.s.metrics/metrics/volume/terms"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount/objects?kind=USED_BY&types=SEMANTIC_MODEL"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> column = "objects/column/dw.s.orders.amount/terms"
>>> metric = "objects/semantic_model/dw.s.metrics/metrics/volume/terms"
>>> binding = {"termsToAdd": [approved["name"]]}
>>> _ = request("POST", column, json=binding)
>>> _ = request("POST", metric, json=binding)
>>> filters = {"kind": "USED_BY", "types": "SEMANTIC_MODEL"}
>>> bindings = request("GET", path + "/objects", params=filters)
>>> [(b["object"]["fullName"], b["metric"]) for b in bindings["bindings"]]
[('dw.s.metrics', 'volume')]
```

</TabItem>
</Tabs>

`IMPLEMENTED_BY` supports catalogs, schemas, tables, views, table columns, filesets, topics and
models. Bind a view at the view level. For `USED_BY`, address the metric through its semantic
model and use `SEMANTIC_MODEL` as the type filter. A binding grants no access to its target.

## Find a term or start from an object

Use `match` for an exact name or synonym, or `nameContains` to browse by a literal name fragment.
The `Sales` filter includes its visible subdomains, so it finds the term in `Retail`. The detailed
response identifies which input matched and how.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" --get \
  -H "Accept: application/vnd.gravitino.v1+json" \
  --data-urlencode "details=true" \
  --data-urlencode "match=order value" \
  --data-urlencode "domain=Sales" \
  --data-urlencode "status=APPROVED" \
  --data-urlencode "bindings=true" \
  "${API}/terms"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> matches = request("GET", "terms", params={
...     "details": "true", "match": "order value", "domain": "Sales",
...     "status": "APPROVED", "bindings": "true",
... })["terms"]
>>> [(t["name"], t["matchedBy"][0]["field"], t["bindingsTruncated"]) for t in matches]
[('Order amount', 'SYNONYM', False)]
```

</TabItem>
</Tabs>

To go the other way, start at a table and request `children=true` to include its columns.
Check the top-level `terms` for direct bindings and each child's `terms` for bindings on that
column. The same option on a semantic model includes its metrics.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/objects/table/dw.s.orders/terms?children=true&status=APPROVED"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> reverse = request("GET", "objects/table/dw.s.orders/terms", params={
...     "children": "true", "status": "APPROVED",
... })
>>> [c["name"] for c in reverse["children"]
...  if "Order amount" in [t["name"] for t in c["terms"]]]
['amount']
```

</TabItem>
</Tabs>

The `bindings=true` option above previews up to 20 visible bindings per matching term. When
`bindingsTruncated` is true, fetch `GET /terms/{term}/objects` for that term.
The endpoint returns all visible matches in one response and accepts `kind` and `types` filters.
A broad lookup can return HTTP 400 with `LookupTooBroadException`. Omit the binding preview,
then fetch bindings for the term you select. Narrow the lookup if it still exceeds the limit.
Agents can use `resolve_business_term` for exact matching and `list_metadata_by_term` for the
full binding list. See the [MCP glossary tools](./gravitino-mcp-server.md#business-glossary-read-only)
and the [Glossary REST specification](./open-api/terms.yaml).

## Access and ownership

With authorization enabled, grant definition privileges on the metalake or on a domain. A term
inherits grants from its governing domain and that domain's current parent. An explicit deny on any of these
scopes or on the metalake overrides an allow for that privilege. The metalake owner can access all terms.

`VIEW_DEFINITION` reads approved and deprecated terms. `CREATE_DEFINITION` includes view, permits
creation, and lets owners edit their own terms and read their drafts. Members of an owning group
qualify. `MANAGE_DEFINITIONS` includes create and view, permits editing other owners' terms, and is
required to delete a visible term. Under deferred publication, a manager can delete a draft
(including an unpublished create) or a deprecated term. Deprecate a live approved term before
deleting it. Under immediate publication, explicitly approving or deprecating
a term also requires management access. With the default policy, omitting the status on creation
publishes an approved term and makes the registered creator its owner.
See [glossary privileges](./security/access-control.md#glossary-privileges).

Each term and Knowledge Base Article belongs to one governing domain. Creating a metalake also
creates its published `General` domain. Omitting the domain or sending an empty `domains` array
assigns the definition to `General`.
Reads only return domains visible to the caller.
Selecting a domain other than `General` also requires Domain read access (`USE_DOMAIN` for a
published domain or `MANAGE_DOMAIN` for a draft). Create a term with effective `CREATE_DEFINITION` at
its destination. To move an existing term,
send `removeDomain` and `addDomain` together in one update. When moving from `General`,
`addDomain` alone selects the new domain. For an immediate move or a draft
move the editor needs effective `CREATE_DEFINITION` at the destination. To clear the domain,
send only `removeDomain` to move the term to `General`. Under an approval policy the editor
can propose moving an approved term, and a steward with effective `MANAGE_DEFINITIONS` at the
destination approves or rejects the proposal. Its published domain applies until approval.
If the destination is deleted before approval, publication fails. A steward with effective
`MANAGE_DEFINITIONS` on the published term can still reject the proposal.

Before upgrading a development database, rename any user-created domain called `General` so its
grants stay with the original domain. Choose one governing domain for each term or article
that has several and remove the other memberships. The 1.3.0-to-2.0.0 upgrade creates a
`General` domain in each existing metalake and assigns definitions without a membership to it. Until a legacy definition has one governing domain, reads retain its stored
memberships and their deny rules. Binding a term to another domain's assets
does not change its governing domain or grant privileges on the term.

For bindings, a caller who can
edit the term can associate it with a readable target. A caller with administrative authority on
the target can associate a readable approved term. For a column, the target check applies to its
table, and for a metric it applies to its semantic model. An empty binding list means the caller
has no visible matches.

## What happens when bound metadata changes?

Bindings follow registered identities. Renaming an object preserves its bindings when its identity
is preserved. Removing a column or metric retires its bindings. Renaming a metric gives it a new
identity, so bind the new metric explicitly. For an external table, a concurrent load during a
column rename can also retire the original column identity. Verify the renamed column's bindings
before relying on them.

External DDL can finish before Gravitino updates its local metadata. After a partial failure, inspect
the external object, reload it in Gravitino, then check bindings from the term and the target.
Reloading an existing table can reconcile removed columns. A dropped table cannot be reloaded to
perform that reconciliation. An external system can also reuse a name without supplying a stable
identity. Verify the current identities on both sides before retrying DDL or reattaching terms.

## Remove the example terms

To retire a term while retaining its definition and bindings, change its status to `DEPRECATED`.
To clean up this walkthrough, delete the two terms you created. Deleting a term removes its
memberships, relationships and bindings.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X DELETE \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Order%20amount"

curl --fail-with-body -u "${GRAVITINO_USER}:dummy" -X DELETE \
  -H "Accept: application/vnd.gravitino.v1+json" \
  "${API}/terms/Sales%20measure"
```

</TabItem>
<TabItem value="python" label="Python">

```pycon
>>> request("DELETE", path)["dropped"]
True
>>> request("DELETE", "terms/" + quote(parent["name"], safe=""))["dropped"]
True
```

</TabItem>
</Tabs>
