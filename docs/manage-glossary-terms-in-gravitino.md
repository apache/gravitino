---
title: "Manage Glossary Terms"
slug: /manage-glossary-terms-in-gravitino
keyword: "glossary terms, publication, term bindings, REST API, Gravitino"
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

## Introduction

This walkthrough creates and publishes `Order amount`, binds it to a table column and a metric,
and looks up the definition from those objects. The REST and Python examples use the same
requests. For term relationships, publication states, and binding types, see
[Business Glossary](./business-glossary.md).

## Before you begin

Use a test metalake with simple authentication and the default immediate publication policy.
Run the examples as its owner. The walkthrough creates `Sales measure` and `Order amount` and
looks up the synonym `order value`. Choose a metalake where these names and the synonym are unused.

For the domain example, use a published `Retail` subdomain of `Sales`. To use the built-in
`General` domain instead, replace `Retail` when creating the draft and `Sales` when searching.
The binding examples also use table column `dw.s.orders.amount` and metric `volume` in semantic
model `dw.s.metrics`. Substitute objects from your test metalake.
See [Create a subdomain](./manage-domains-in-gravitino.md#create-a-subdomain).

Set the following variables in your shell, replacing the values with your server, metalake, and user.

```bash
export GRAVITINO_URI=http://localhost:8090
export METALAKE=test
export GRAVITINO_USER=admin
```

Choose one tab and run its examples in order in the same session. The REST examples use `curl`
and `jq`. For Python, install `httpx` in your Python environment and start Python from that shell.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
lake=$(jq -rn --arg name "$METALAKE" '$name | @uri')
api="${GRAVITINO_URI%/}/api/metalakes/$lake"
term_url="$api/terms/Order%20amount"

request() {
  curl --silent --show-error --fail-with-body \
    --user "${GRAVITINO_USER}:dummy" \
    --header 'Content-Type: application/json' "$@"
}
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

## Create and publish a term

Create `Sales measure` first, then save `Order amount` as a draft in the `Retail` domain.
Set `broader` to the first term's name and add `order value` as a synonym.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
request -X POST \
  -d '{"name":"Sales measure"}' \
  "$api/terms" | jq '.term.name'

draft=$(request -X POST \
  -d '{
    "name": "Order amount",
    "definition": "Value of an order before discounts, in the order currency.",
    "status": "DRAFT",
    "synonyms": ["order value"],
    "broader": ["Sales measure"],
    "domains": ["Retail"]
  }' \
  "$api/terms")
draft_token=$(printf '%s' "$draft" | jq -er '.term.revisionToken')
printf '%s' "$draft" | jq '.term | {name, status, domains}'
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

With the default policy, omitting `status` published `Sales measure` immediately. To publish the
`Order amount` draft, send its `revisionToken` as `expectedRevision` and set the status to
`APPROVED`. Then request the term's broader hierarchy to verify the link to `Sales measure`.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
publish=$(jq -n --arg token "$draft_token" '{
  expectedRevision: $token, updates: [{"@type": "setStatus", status: "APPROVED"}]
}')
request -X PUT -d "$publish" "$term_url" | jq '.term | {name, status}'
request "$term_url/hierarchy?direction=BROADER" | jq '[.terms[].name]'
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

### Read a previous revision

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
request "$term_url/revisions?limit=2" | jq '.revisions'

request "$term_url/revisions/1" | jq '.term.status'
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

### Handle a stale edit

The draft token became stale when you published the term. Reusing it returns HTTP 409 with
`TermVersionConflictException`. Reload the term and compare your edit with the current definition
before using the new token. The final read below shows that the published definition is intact.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
edit=$(jq -n --arg token "$draft_token" '{
  expectedRevision: $token,
  updates: [{"@type": "updateDefinition", newDefinition: "Includes discounts."}]
}')
curl --silent --show-error --include --write-out '\n' --user "${GRAVITINO_USER}:dummy" \
  --header 'Content-Type: application/json' -X PUT -d "$edit" "$term_url"
request "$term_url" | jq -r '.term.definition'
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

### Publication under an approval policy

Create and edit responses include `term.publication`. Its `revisionId` identifies the returned
business revision, and `publishedRevisionId` and `candidateRevisionId` identify the current
published and pending revisions. Under an approval policy, a saved draft has state `DRAFT` and a
submitted candidate has state `SUBMITTED`. Both have term status `DRAFT`. Clients that only read the
legacy fields can fetch the term after writing to see the published definition, if one exists.
Use the draft's `revisionToken` to continue editing it. A submitted candidate is frozen.
A reviewer can return it to draft, after which you can edit with the new draft token.
Use the live term's token to start a separate proposal. While a rename awaits approval, edit a
published term by its live name. For a term awaiting first publication, use its current candidate name.

### Edit and read directional relationships

To create a term with direct parts, include their names in the create request, for example
`{"name":"Revenue","contains":["Net revenue"]}`. All parts must already exist and be readable.
If any target is missing or hidden, the request creates neither the term nor its links.

Use `PUT /metalakes/{metalake}/terms/{term}` with the usual `updates` array. For example,
`{"updates":[{"@type":"addContains","contained":"Net revenue"}]}` makes the named term
a direct part of the root. Use `removeContains` with the same field to remove that edge.
Use `setReplacement` with the `replacement` field on a deprecated root to designate an
approved successor. To deprecate a term and assign its successor in one revision, send
both updates in the same request.

```json
{
  "updates": [
    {"@type": "setStatus", "status": "DEPRECATED"},
    {"@type": "setReplacement", "replacement": "Net revenue"}
  ]
}
```

Omit the second update to deprecate a term without assigning a successor. A later
assignment replaces the previous successor atomically. A published transition from
`DEPRECATED` to `APPROVED` or `DRAFT` removes the outgoing link. Earlier revisions
retain its identity. Saving a private draft under an approval policy preserves the live link.
Use `clearReplacement` with the expected successor name to remove that assignment.

Existing asset and metric bindings stay on their original term. When editing a pending
version, send its revision token in the usual `expectedRevision` field.

A reviewer must be able to read the other term in each relationship the candidate adds or removes.
This includes removing a broader term or a related term. If the reviewer cannot read that term,
the candidate stays submitted and the live relationship is preserved. Another authorized reviewer
who can read both terms can publish the same candidate. An edit that leaves a relationship
unchanged can be published without read access to the other term.

Read direct neighbors with `GET /metalakes/{metalake}/terms/{term}/relations?direction=CONTAINS`.
Use `CONTAINED_BY` for the reverse lookup, and `REPLACED_BY` or `REPLACES` for successors or
predecessors. The optional `status` filter applies to the root and the visible neighbors.
Java applications can call this REST endpoint directly. Implementing
`GlossaryOperations.listTermRelations` in the Java client is tracked in
[the Java glossary client issue](https://github.com/apache/gravitino/issues/15549).

## Bind the definition to data

A column that stores the order amount **implements** the term. A metric that aggregates that
amount **uses** it. Attach the term from each target. Send `termsToRemove` on the same endpoint to
unbind it. A request containing both additions and removals takes effect atomically.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
request -X POST \
  -d '{"termsToAdd":["Order amount"]}' \
  "$api/objects/column/dw.s.orders.amount/terms" > /dev/null

request -X POST \
  -d '{"termsToAdd":["Order amount"]}' \
  "$api/objects/semantic_model/dw.s.metrics/metrics/volume/terms" > /dev/null

request "$term_url/objects?kind=USED_BY&types=SEMANTIC_MODEL" | jq -c '.bindings[] | [.object.fullName, .metric]'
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

`IMPLEMENTED_BY` supports catalogs, schemas, tables, views, table and view columns, filesets, topics,
models and semantic models. To bind the semantic model `dw.s.metrics` itself, send the same
POST request to `$api/objects/semantic_model/dw.s.metrics/terms`. When listing bindings with
`types=SEMANTIC_MODEL`, use `kind=IMPLEMENTED_BY` for the model or `kind=USED_BY` for its
metrics. A binding grants no access to its target.

Use GET or POST on `$api/objects/view/dw.s.active_orders/column-terms?viewColumn=net.usd` to read or
change terms on the registered view output `net.usd`. Encode the exact output name as one
query parameter value. Dots in the output name are literal. Names are case-sensitive and may
contain up to 300 Unicode code points. The view and its outputs have independent bindings.
Access follows the parent view. Read both with `$api/objects/view/dw.s.active_orders/terms?children=true`.

When listing bindings for a term, `types=COLUMN` includes table columns and view outputs.
A view output binding includes the parent view and exact output name.

```json
{"kind":"implemented_by","object":{"type":"view","fullName":"dw.s.active_orders"},"viewColumn":"net.usd"}
```

Use `object.fullName` and `viewColumn` in the view output URL above, even if a table has
the same name. GET on `$api/objects/column/dw.s.active_orders.amount/terms` accepts simple
column names and prefers a registered table, even if it lacks that column. POST on that URL
targets table columns only. If a view replaces the table, retrying a table column write cannot
change the view's bindings. Always use `column-terms?viewColumn=...` to write view outputs.

Gravitino retires bindings when it persists a view version that removes or renames an
output. Reusing the old name after that does not restore its bindings. External changes
that do not update the registered view, including replacements through Iceberg REST, do
not trigger cleanup.

Java applications can use the REST endpoints above to list, add or remove terms.
In the Java client, `View.supportsTerms()`, `Column.supportsTerms()` and
`SemanticModel.supportsTerms()` currently throw `UnsupportedOperationException`.
Java client support is tracked in [#15549](https://github.com/apache/gravitino/issues/15549).

## Find a term or start from an object

Use `match` for an exact name or synonym, or `nameContains` to browse by a literal name fragment.
The `Sales` filter includes its visible subdomains, so it finds the term in `Retail`. The detailed
response identifies which input matched and how.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
request --get \
  --data-urlencode "details=true" \
  --data-urlencode "match=order value" \
  --data-urlencode "domain=Sales" \
  --data-urlencode "status=APPROVED" \
  --data-urlencode "bindings=true" \
  "$api/terms" | jq -r '.terms[] | [.name, .matchedBy[0].field] | @tsv'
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
request "$api/objects/table/dw.s.orders/terms?children=true&status=APPROVED" | \
  jq -r '.children[] | select(any(.terms[]; .name == "Order amount")) | .name'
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
inherits grants from its governing domain and that domain's current parent. An explicit deny on
any of these scopes or on the metalake overrides an allow for that privilege. The metalake owner
can access all terms.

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

A caller who can edit the term can bind it to a readable target. A caller with administrative
authority on a target can bind a readable approved term. For a column, Gravitino checks
the parent table or view. For a metric, it checks the semantic model. An empty binding list means the caller has no visible
matches. Binding a term to another domain's assets preserves the term's governing domain and
permissions.

### Upgrade existing definitions

Before upgrading a development database, rename any user-created domain called `General` so its
grants stay with the original domain. Choose one governing domain for each term or article
that has several and remove the other memberships. The 1.3.0-to-2.0.0 upgrade creates a
`General` domain in each existing metalake and assigns definitions without a membership to it.
Until a legacy definition has one governing domain, reads retain its stored memberships and their
deny rules.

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
If you plan to follow the [Knowledge Base Articles walkthrough](./knowledge-base-articles.md),
keep `Order amount` until you finish that example. Then delete the two terms you created. Deleting
a term removes its memberships, relationships and bindings.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
request -X DELETE "$term_url" | jq '.dropped'
request -X DELETE "$api/terms/Sales%20measure" | jq '.dropped'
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
