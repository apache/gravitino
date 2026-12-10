---
title: "Knowledge Base Articles"
slug: /knowledge-base-articles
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

## Explain an order amount

The Glossary Term **Order amount** defines the value of an order before discounts, in the order
currency. An analyst investigating a difference between an order total and a payment needs more
than that definition. A Knowledge Base Article can show the calculation and link it to the Term
and the column used in the report.

This walkthrough uses Python and `httpx` to call a Gravitino server with simple authentication.
Set `GRAVITINO_URI` to the server address, `METALAKE` to a test metalake, and `GRAVITINO_USER`
to its owner. The example uses an approved Term named `Order amount`, a published `Retail`
Domain, and the column `dw.s.orders.amount` from the [glossary term walkthrough](./manage-glossary-terms-in-gravitino.md).
Keep those resources available until you finish. The server generates a name for the new Article.

```pycon
>>> import os
>>> from urllib.parse import quote
>>> import httpx
>>> api = os.environ["GRAVITINO_URI"].rstrip("/") + "/api/metalakes/" + quote(os.environ["METALAKE"], safe="") + "/"
>>> client = httpx.Client(base_url=api, auth=(os.environ["GRAVITINO_USER"], "dummy"))
>>> def request(method, path, **options):
...     return client.request(method, path, **options).raise_for_status().json()

```

## Draft and publish the explanation

Create the Article as a draft while editing it. Omitting `status` publishes an Article immediately.
The body can contain Markdown or HTML. Here the author gives a worked example that a reader can
check against an order.

```pycon
>>> column = {"type": "COLUMN", "namespace": ["dw", "s", "orders"], "name": "amount"}
>>> text = "For a 100 USD order with a 10 USD discount, report 100 USD as order amount and 90 USD after discount."
>>> draft = request("POST", "kb-articles", json={
...     "title": "Reconcile order amounts and payments", "status": "DRAFT",
...     "body": {"format": "MARKDOWN", "content": text},
...     "domains": ["Retail"], "terms": ["Order amount"], "objects": [column],
... })["article"]
>>> path = "kb-articles/" + quote(draft["name"], safe="")
>>> draft["status"]
'DRAFT'

```

Publish the draft using the revision you reviewed. A second editor who uses the old revision
gets HTTP 409.

```pycon
>>> publish = {"@type": "updateStatus", "newStatus": "PUBLISHED"}
>>> published = request("PUT", path, json={"expectedRevision": draft["revisionToken"], "updates": [publish]})["article"]
>>> published["status"]
'PUBLISHED'
>>> edit = {"@type": "updateBody", "newBody": {"format": "MARKDOWN", "content": "Revised example."}}
>>> client.put(path, json={"expectedRevision": draft["revisionToken"], "updates": [edit]}).status_code
409

```

`GET /kb-articles/{article}` returns metadata under `article`. To reconcile a body edit, read
`GET /kb-articles/{article}/content`. Its response contains `body` and `revisionToken` at the
top level. Compare the stored text with your edit and send that token as `expectedRevision`.
Gravitino keeps only the current body, so an unconditional replacement can overwrite another
author's changes.

```pycon
>>> content_path = path + "/content"
>>> current = request("GET", content_path)
>>> current["body"]["content"] == text
True
>>> edit["newBody"]["content"] = current["body"]["content"] + " Compare amounts in the order currency."
>>> updated = request("PUT", path, json={"expectedRevision": current["revisionToken"], "updates": [edit]})["article"]
>>> request("GET", content_path)["body"]["content"].endswith("Compare amounts in the order currency.")
True

```

## Find the explanation from a report

A search returns Article summaries. Use the immutable Article name to fetch the body after a
reader selects a result. The first lookup below searches the body for a phrase within the
`Retail` Domain. The next two start from the business Term and from the report column.

```pycon
>>> def found(**filters):
...     offset = 0
...     while True:
...         page = request("GET", "kb-articles", params={**filters, "limit": 20, "offset": offset})
...         if any(row["name"] == draft["name"] for row in page["articles"]):
...             return True
...         if not page["hasMore"]:
...             return False
...         offset += len(page["articles"])
>>> found(q="90 USD after discount", domain="Retail", status="PUBLISHED")
True
>>> found(term="Order amount")
True
>>> found(objectType="COLUMN", namespace=["dw", "s", "orders"], name="amount")
True

```

Term and asset lookups return published Articles by default. When a detail view has more
bindings, fetch `GET /kb-articles/{article}/terms` or `GET /kb-articles/{article}/objects` with
`limit` and `offset`. Each page reflects the bindings visible at the time of the request.

An MCP client can follow the same path with `list_kb_articles_for_object` or
`list_kb_articles_for_term`, then call `get_kb_article` to read the selected explanation.
Use `search_kb_articles` for a keyword search. These tools expose published Articles that the
caller can read. See the [MCP tool guide](./gravitino-mcp-server.md#knowledge-base-articles-read-only).

## Access and maintenance

With authorization enabled, metalake `VIEW_DEFINITION` lets readers see published and deprecated
Articles across the metalake. Domain membership groups Articles for discovery. Readable bindings
depend on the caller's access to each target. Draft privacy requires authorization. Owners with
effective view and create privileges can read, edit, and delete their own drafts. Managers with
effective view and `MANAGE_DEFINITIONS` can also maintain other authors' Articles.

Article editors can use `GET /api/metalakes/{metalake}/kb-articles/{article}/terms/names` to page through the names of
all live Terms bound to the Article. Use `addTerms` with the exact name of an approved Term
or `removeTerms` with a bound name. Opening a Term definition requires Glossary read access.
Use `GET /api/metalakes/{metalake}/kb-articles/{article}/objects/identifiers` to list all live
asset bindings for editing. Each entry in `objects` contains the type, namespace and name accepted
by `removeObjects`. An editor can remove a bound asset after losing read access to it.
Adding an asset requires read access.

Both editor endpoints accept `?limit=20&offset=0`. When `hasMore` is true, advance the offset
by the number of entries returned. Concurrent edits can shift offset-based pages. Term names
also support continuation with `nextCursor` supplied as `cursor` in place of `offset`.

If an owner leaves, ask the metalake owner to reassign the Article through the Owner API.
Domain administrators can see the name and type of a hidden draft in the Domain's definition
member list for cleanup. Reading its body still requires Article access.
The server setting `gravitino.kb.article.maxBodyBytes` limits the body size in UTF-8 bytes
and defaults to 1 MiB.

After an external schema change, reload the affected table and check its Article bindings.
A new column with the same name has a new identity and needs an explicit binding. Set an Article
to `DEPRECATED` to retire its guidance, or delete the example Article when finished.

```pycon
>>> request("DELETE", path)["dropped"]
True
>>> client.close()

```

See the [Article REST specification](./open-api/kb-articles.yaml) for request fields and responses.
