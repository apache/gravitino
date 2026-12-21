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

# Policy selector expressions

This proposal adds `EXPRESSION` as an optional selector type for a
[policy-to-tag association](policy-on-tag.md).

## Existing selectors

You can keep using the same selector JSON for new associations. Existing associations
require no migration. The following examples assume the policy is bound to `classification`.

| Existing selector | Equivalent expression |
| --- | --- |
| `{"type": "ALL_VALUES"}` | `TAG('classification')` |
| `{"type": "TAG_VALUE", "value": "pii"}` | `VALUE CONTAINS 'pii'` |
| `{"type": "TAG_VALUES", "values": ["pii", "financial"]}` | `VALUE CONTAINS 'pii' OR VALUE CONTAINS 'financial'` |

Only `EXPRESSION` uses the `expression` field. The existing selectors retain their
[validation and matching rules](../docs/policies.md#policy-to-tag-associations).

## Expression example

A masking policy bound to `classification` applies to PII in either the finance or medical
domain, unless the object carries the `exempt` tag.

```json
{
  "type": "EXPRESSION",
  "expression": "VALUE CONTAINS 'pii' AND (TAG('domain') CONTAINS 'finance' OR TAG('domain') CONTAINS 'medical') AND NOT TAG('exempt')"
}
```

**The bound tag must be present.** Even a selector consisting only of `NOT TAG('exempt')`
can match through this association only if the object has `classification`. If a policy has
several associations, any matching association selects it.

## Syntax

The `expression` field must contain one complete expression in the following EBNF grammar.

```ebnf
expression  ::= conjunction ("OR" conjunction)*
conjunction ::= unary ("AND" unary)*
unary       ::= "NOT" unary | "(" expression ")" | predicate
predicate   ::= "VALUE" "CONTAINS" string
              | "TAG" "(" string ")" ("CONTAINS" string)?
string      ::= "'" ([^'] | "''")+ "'"
```

Keywords are case-insensitive. Whitespace separates adjacent keywords and is optional
between other tokens. Tag names and values must be nonblank. Inside a string, two single
quotes represent one single quote, as in `'O''Brien'`.

`NOT` binds more tightly than `AND`, which binds more tightly than `OR`. Parentheses override
this order. For example, `NOT TAG('A') OR TAG('B')` means `(NOT TAG('A')) OR TAG('B')`,
whereas `NOT (TAG('A') OR TAG('B'))` requires both tags to be absent.

Reject invalid expressions when creating or updating the association.

## Predicate semantics

| Predicate | True when |
| --- | --- |
| `VALUE CONTAINS 'pii'` | The bound tag's effective values include `pii`. |
| `TAG('domain')` | The object has an effective `domain` assignment, even with no values. |
| `TAG('domain') CONTAINS 'finance'` | The effective `domain` values include `finance`. |

Values match exactly and are case-sensitive. To require two values on the bound tag, use
`VALUE CONTAINS 'pii' AND VALUE CONTAINS 'financial'`.

## Missing and empty assignments

Assume the bound tag is present. A missing tag and a tag with no values both fail
`CONTAINS`. Use a presence check to distinguish them.

| Effective `domain` | `TAG('domain')` | `NOT (TAG('domain') CONTAINS 'finance')` |
| --- | --- | --- |
| Absent | false | true |
| `[]` | true | true |
| `["finance", "risk"]` | true | false |
| `["medical"]` | true | true |

## Evaluation

Resolve all effective tags and values once per object using the existing inheritance rules.
The nearest assignment replaces the entire inherited value set, even when empty.
Load candidate associations by bound tag in batches. Parse each distinct expression once
per batch. Evaluate all selectors against the object's shared in-memory tag map, using
short-circuit evaluation for `AND` and `OR` without additional storage reads per predicate.
