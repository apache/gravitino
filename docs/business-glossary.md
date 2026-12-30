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

## Glossary terms in a metalake

A business glossary gives people working in the same metalake a shared vocabulary. For example,
a retail team might define **Order amount** as the value of an order before discounts, expressed
in the order currency. An analyst who finds this term can see which column stores the amount and
which metrics use it. Someone starting from the column can find the same definition.

For a worked example that creates this term and connects it to data, see
[Manage Glossary Terms](./manage-glossary-terms-in-gravitino.md).

## Glossary term model

Each new term belongs to one metalake and one governing [domain](./domains.md). Term names are
unique across the metalake, including terms in different domains.

| Component                          | How it is used                                                                                                                           |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `name` and `synonyms`              | A name is unique within the metalake after whitespace and case normalization. Several terms can share a synonym.                         |
| `definition` and `status`          | The meaning of the term and its lifecycle status (`DRAFT`, `APPROVED`, or `DEPRECATED`).                                                 |
| `domains`                          | The governing domain controls discovery and access. New terms default to `General`.                                                      |
| `broader`, `narrower`, `related`   | Set broader terms to build a hierarchy. Gravitino derives narrower terms. Related terms have a symmetric link.                           |
| `contains` and `replacedBy`        | Direct parts of a whole and the successor assigned to a deprecated term. Historical revisions record both relationships.                 |
| `links`, `properties`, `sourceRef` | Reference links, string properties, and an optional unique identifier from an external system.                                           |
| `publication` and `revisionToken`  | Publication identifies the returned, published, and candidate revisions. Pass the token as `expectedRevision` for a conditional edit.    |
| `IMPLEMENTED_BY` and `USED_BY`     | A metadata object such as a table column implements a term. A semantic model metric uses it. Query bindings from the term or the object. |

## Names and relationships

`order value` can be a synonym for `Order amount`. A term name cannot also be a synonym. Several
terms can share a synonym, so a search can return more than one definition.

`Sales measure` can be a broader term for `Order amount`. Gravitino then shows `Order amount` as a
narrower term of `Sales measure`. A term can have several broader terms. The hierarchy allows up
to 20 links along a path and rejects cycles. A `related` link is symmetric and connects terms
outside the same ancestor chain. A hierarchy read follows visible terms with the requested status
and stops when a term is hidden or filtered out.

For requests that add or remove parts, assign an approved successor, and look up either direction,
see [Edit and read directional relationships](./manage-glossary-terms-in-gravitino.md#edit-and-read-directional-relationships).

## Publication and access

A draft lets its authors develop a definition. An approved term is available for discovery by
readers with the appropriate privileges. A deprecated term keeps a retired definition available
for reference. The glossary MCP tools expose readable approved terms.

With an approval policy, a published definition stays visible while a proposed revision awaits
review. The term's publication metadata distinguishes the published and candidate revisions.
A term's governing domain, its current parent domain and the metalake determine which definition
privileges apply. See [Glossary privileges](./security/access-control.md#glossary-privileges).

## Bindings to data and metrics

A binding records how a term relates to data. The column `dw.s.orders.amount` **implements**
the definition of `Order amount` (`IMPLEMENTED_BY`). The metric `volume` in the `dw.s.metrics`
[semantic model](./semantic-models.md) **uses** that definition (`USED_BY`). The semantic model
itself can also implement a term. You can add or remove its direct binding independently of its
metric bindings. Readers can follow each binding from the term or from the object, subject to
their existing access.

For the requests that establish these bindings, see
[Bind the definition to data](./manage-glossary-terms-in-gravitino.md#bind-the-definition-to-data).
