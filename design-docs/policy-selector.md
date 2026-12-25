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
| `{"type": "ALL_VALUES"}` | `has_tag('classification')` |
| `{"type": "TAG_VALUE", "value": "pii"}` | `has_tag_value('classification', 'pii')` |
| `{"type": "TAG_VALUES", "values": ["pii", "financial"]}` | `has_tag_value('classification', 'pii') OR has_tag_value('classification', 'financial')` |

Only `EXPRESSION` uses the `expression` field. The existing selectors retain their
[validation and matching rules](../docs/policies.md#policy-to-tag-associations).

## Expression example

A masking policy bound to `classification` applies to PII in either the finance or medical
domain, unless the object carries the `exempt` tag.

```json
{
  "type": "EXPRESSION",
  "expression": "has_tag_value('classification', 'pii') AND (has_tag_value('domain', 'finance') OR has_tag_value('domain', 'medical')) AND NOT has_tag('exempt')"
}
```

**The bound tag must be present.** Even a selector consisting only of `NOT has_tag('exempt')`
can match through this association only if the object has `classification`. If a policy has
several associations, any matching association selects it.

## Syntax

Use double quotes for JSON keys and string values, including the entire `expression` value.
Inside the expression, enclose tag names and values in single quotes. For example, the JSON
string `"has_tag_value('owner', 'O''Brien')"` tests for the value `O'Brien`. Two consecutive
single quotes represent one literal single quote.

After JSON decoding, the expression must match the following EBNF grammar. Double quotes in
the grammar delimit literal tokens and are not part of those tokens.

```ebnf
expression  ::= conjunction ("OR" conjunction)*
conjunction ::= unary ("AND" unary)*
unary       ::= "NOT" unary | "(" expression ")" | predicate
predicate   ::= "has_tag" "(" string ")"
              | "has_tag_value" "(" string "," string ")"
string      ::= "'" ([^'] | "''")+ "'"
```

Function names and logical operators are case-insensitive. Whitespace separates adjacent
words and is optional between other tokens. Tag names and values must be nonblank.

`NOT` binds more tightly than `AND`, which binds more tightly than `OR`. Parentheses override
this order. For example, `NOT has_tag('A') OR has_tag('B')` means
`(NOT has_tag('A')) OR has_tag('B')`, whereas `NOT (has_tag('A') OR has_tag('B'))` requires both
tags to be absent.

Reject invalid expressions when creating or updating the association.

## Predicate semantics

Both functions take the tag name as their first argument, even when testing the bound tag.

| Predicate | True when |
| --- | --- |
| `has_tag_value('classification', 'pii')` | The effective `classification` values include `pii`. |
| `has_tag('domain')` | The object has an effective `domain` assignment, even with no values. |
| `has_tag_value('domain', 'finance')` | The effective `domain` values include `finance`. |

Values match exactly and are case-sensitive. To require two values on the bound tag, use
`has_tag_value('classification', 'pii') AND has_tag_value('classification', 'financial')`.

## Missing and empty assignments

Assume the bound tag is present. `has_tag_value` returns false for both a missing tag and
a tag with no values. Use `has_tag` to distinguish them. The first column shows the effective
values as JSON arrays, so their strings use double quotes.

| Effective `domain` | `has_tag('domain')` | `NOT has_tag_value('domain', 'finance')` |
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
