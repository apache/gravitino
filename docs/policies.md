---
title: "Policies"
slug: "/policies"
keyword: "policy, policies, governance, tags, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

A policy is a named set of rules in a metalake. Associate it with a tag, then assign that tag to
metadata objects. When a client reads an object's policies, Gravitino finds its effective tags and
returns the enabled policies whose association selectors match. The policy remains a separate
object: changing its rules updates every object where it applies.

Policies come in two kinds. Built-in policy types have rules and consumers defined by Gravitino.
Custom policies carry rules that your own system interprets. For example, the table maintenance
service consumes the built-in Iceberg compaction policy.

## Quick Start

1. [Create a policy](./manage-policies-in-gravitino.md#create-a-policy) and
   [create a tag](./manage-tags-in-gravitino.md#create-a-tag) in the same metalake.
2. [Associate the policy with the tag](./manage-policies-in-gravitino.md#associate-a-policy-with-a-tag).
   Choose `ALL_VALUES` to match tag presence or `TAG_VALUE` to match when an assignment contains
   one specified value.
3. [Assign the tag](./manage-tags-in-gravitino.md#object-operations) to an object or its ancestor.
4. [List the object's policies](./manage-policies-in-gravitino.md#list-policies-on-an-object) to
   confirm the result.

For example, associate `retention_30d` with `data_domain` using
`TAG_VALUE("finance")`. A table with an effective `data_domain=finance` assignment receives the
policy. A table with only `data_domain=risk` does not.

## The Policy Model

### Policy Types and Content

| Type                                 | Rules                                    | Consumer                     |
| ------------------------------------ | ---------------------------------------- | ---------------------------- |
| `system_iceberg_compaction`          | Compaction thresholds and scheduling     | Table maintenance service    |
| `system_iceberg_rewrite_manifests`   | Manifest count threshold and target spec | Table maintenance service    |
| `system_iceberg_snapshot_expiration` | Snapshot retention age and retain-last   | Table maintenance service    |
| `system_iceberg_orphan_file_removal` | Orphan-file cleanup options              | Table maintenance service    |
| `system_row_filter`                  | Row-filter expression                    | Experimental Iceberg REST    |
| `system_column_mask`                 | Column-mask expression                   | Experimental Iceberg REST    |
| `system_access_control`              | Privileges and applicable roles          | Built-in authorizer (opt-in) |
| `custom`                             | A free-form map that you define          | A system that you provide    |

Iceberg maintenance policy fields are documented in
[Iceberg compaction policy](./iceberg-compaction-policy.md),
[Iceberg rewrite manifests policy](./iceberg-rewrite-manifests-policy.md),
[Iceberg snapshot expiration policy](./iceberg-snapshot-expiration-policy.md), and
[Iceberg orphan file removal policy](./iceberg-orphan-file-removal-policy.md).
Before and after Validation metrics reported by the Table Maintenance Service are listed in
[Service](./table-maintenance-service/service.md#validation-before-and-after-metrics).

Row-filter and column-mask policies can be associated with tags and returned as read restrictions
by the experimental Iceberg REST service. Compatible readers enforce those restrictions. The
stable service does not load the experimental provider by default. Access-control policy
enforcement remains separate.

For access-control policy configuration and examples, see
[Tag-Based Access Control](#tag-based-access-control).

### Read-Restriction Expressions

Row-filter and column-mask expressions use `restricted-sql-v1`. A complete definition declares
its parameters and result type before the SQL body:

```sql
(region STRING, owner STRING) RETURNS BOOLEAN -> CASE
  WHEN is_group_member('auditors') THEN region = 'US'
  ELSE owner = CURRENT_USER()
END
```

```sql
(value STRING) RETURNS STRING -> CASE
  WHEN CURRENT_USER() = 'alice' THEN value
  ELSE show_last_4(value)
END
```

The server validates complete definitions on policy creation and content updates. Ordinary policy
metadata reads, renames, and comment updates do not reparse source. The experimental Iceberg REST
loader binds applicable SQL definitions to the request identity and table schema, validates target
nullability, and converts supported expressions to closed Iceberg read restrictions.

#### Types and Operators

Supported declaration types are `BOOLEAN`, signed `INTEGER` and `LONG`, `FLOAT`, `DOUBLE`,
`DECIMAL(p,s)`, `STRING`, `BINARY`, `DATE`, `TIME(6)` and `TIMESTAMP(6)` with or without time zone.
Decimal precision is 1–38 and scale is 0–precision. Omitted temporal precision means 6.
Numeric literals retain exact decimal text until conversion. Overflow, rounding, and implicit
cross-family conversions are rejected. Temporal literals use `DATE '2026-01-01'`, `TIME '12:30:00'`,
`TIMESTAMP '2026-01-01 12:30:00'`, or
`TIMESTAMP WITH TIME ZONE '2026-01-01 12:30:00+00:00'`.

The expression body supports:

- Comparisons `=`, `<>` (`!=`), `<`, `<=`, `>`, `>=` between compatible scalar values.
- `IS NULL` and `IS NOT NULL`; Boolean equality and membership, without ordering.
- `IN` and `NOT IN` with non-empty literal lists, including NULL members.
- Inclusive `BETWEEN` and `NOT BETWEEN` ranges.
- `LIKE` and `NOT LIKE` with a non-empty fixed prefix followed by exactly one `%`. An optional
  single-character `ESCAPE` lets the prefix contain literal `%`, `_`, or the escape character,
  for example `code LIKE 'US!_EAST%' ESCAPE '!'`.
  Other `%` positions and unescaped `_` wildcards are rejected.
- `NOT`, `AND`, `OR`, in that precedence order after predicates; parentheses may nest.
- Searched `CASE WHEN condition THEN result ... ELSE result END` and simple
  `CASE selector WHEN match THEN result ... ELSE result END`. ELSE is optional.

#### Identifiers and Literals

Keywords and built-in function names are case-insensitive. Unquoted identifiers use ASCII
letters or underscore followed by letters, digits or underscores, and normalize to uppercase.
Double-quoted identifiers preserve case; double a quote to escape it. Parameter names must be
unique after normalization. String literals use single quotes, with doubled single quotes for
escaping. Backslashes are literal and Unicode is preserved; isolated surrogates and NUL are rejected.
Comments, statements, semicolons, casts, arithmetic, qualified names, nested fields, subqueries,
unknown functions, exponents, leading `+`, leading zeroes and trailing decimal points are rejected.

#### Resource Limits

Limits apply before normalization and serve different purposes:

| Resource                                                      | Limit           |
| ------------------------------------------------------------- | --------------- |
| Complete definition, including declarations                   | 16 KiB of UTF-8 |
| Expression nodes                                              | 1024            |
| Operation depth, including CASE and function calls            | 16              |
| IN elements, both per list and across the complete definition | 1000            |
| Parenthesis nesting                                           | 64              |
| Declared parameters                                           | 256             |
| Each decoded quoted identifier or string literal              | 4 KiB of UTF-8  |
| Each numeric literal                                          | 256 bytes       |

Node and IN limits allow ordinary SQL predicates and membership lists while bounding parsing and
validation work. Depth limits bound recursive operations independently of expression width. A
consecutive AND/OR chain is one n-ary operation; parentheses alone add no AST nodes or operation
depth. Literal lists and every CASE arm count toward the node limit even if a branch is unreachable.

#### Complete SQL Grammar

The stored definition must match this grammar and consume the complete input. Keywords and
allowlisted function names are case-insensitive; arbitrary function names remain invalid.

```text
definition  := "(" (parameter ("," parameter)*)? ")" RETURNS type "->" expr EOF
parameter   := identifier type
type        := BOOLEAN | INTEGER | LONG | FLOAT | DOUBLE | STRING | BINARY | DATE
             | DECIMAL "(" unsignedInteger "," unsignedInteger ")"
             | TIME ("(" "6" ")")?
             | TIMESTAMP ("(" "6" ")")? ((WITH | WITHOUT) TIME ZONE)?
expr        := orExpr
orExpr      := andExpr (OR andExpr)*
andExpr     := notExpr (AND notExpr)*
notExpr     := NOT* predicate
predicate   := scalar (compareOp scalar
| IS NOT? NULL                           |
| -------------------------------------- |
| NOT? IN "(" literal ("," literal)* ")" |
| NOT? BETWEEN scalar AND scalar         |
| NOT? LIKE string (ESCAPE string)?)?    |
scalar      := identifier | literal | functionCall | caseExpr | "(" expr ")"
functionCall := identifier "(" (expr ("," expr)*)? ")"
caseExpr    := CASE expr? (WHEN expr THEN expr)+ (ELSE expr)? END
compareOp   := "=" | "<>" | "!=" | "<" | "<=" | ">" | ">="
literal     := string | number | TRUE | FALSE | NULL | temporal
temporal    := (DATE | TIME | TIMESTAMP) string | TIMESTAMP WITH TIME ZONE string
number      := "-"? ("0" | nonZeroDigit digit*) ("." digit+)?
unsignedInteger := "0" | nonZeroDigit digit*
digit       := "0" | nonZeroDigit
nonZeroDigit := "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9"
identifier  := unquotedIdentifier | quotedIdentifier
unquotedIdentifier := (asciiLetter | "_") (asciiLetter | digit | "_")*
quotedIdentifier := '"' (nonDoubleQuote | '""')+ '"'
string      := "'" (nonSingleQuote | "''")* "'"
```

`asciiLetter` means A–Z or a–z. You can use `ESCAPE` as an unquoted parameter name. Quote
other grammar keywords when using them as parameter names. Quoted identifiers and strings
preserve Unicode and decode doubled quotes once. SQL literals do not interpret backslashes as
escapes. Every number must end at a token boundary, so `1and TRUE` is invalid. The `AND` in
`BETWEEN` separates its two scalar bounds. `NOT active = TRUE` means `NOT (active = TRUE)`.
Chained comparisons are invalid.

#### Result Types and Binding Contract

A row filter declares zero or more parameters and returns BOOLEAN. When you create a policy or
update its row filter, Gravitino rejects any declared parameter that the expression does not use.
Each input must resolve to exactly one table column under the identifier matching rules and its
declared type must match exactly. Missing, ambiguous or mismatched inputs are errors.
A context-only filter can declare no inputs, as in this example.

```sql
() RETURNS BOOLEAN -> is_group_member('auditors')
```

A column mask has exactly one local parameter and the same result type, including decimal
precision/scale and timestamp time-zone characteristics. Binding applies that parameter to the
selected column regardless of its physical name and inherits that column's nullability. A physical
name that was not declared is not an alias. For example, this can mask either `phone_number` or
`card`, provided its selected column has type STRING:

```sql
(value STRING) RETURNS STRING -> show_last_4(value)
```

BINARY supports null tests and compatible scalar masks, but no value comparisons. BOOLEAN
supports equality and membership; all other supported predicate types also support ordering and
ranges. Temporal literals require matching type keywords, valid calendar/clock values and at most
six fractional digits; timestamp-with-timezone literals require an explicit offset. Integer
literals must fit the signed range and be mathematical integers. Decimals must fit without
rounding. Floating-point literals retain negative zero and reject overflow, infinity and NaN.
Strings compare lexicographically by Unicode code point, case-sensitively and without Unicode
normalization. Constant/context comparisons and bound STRING column predicates use the same order.

#### CASE and SQL NULL Semantics

A searched CASE evaluates conditions in source order; only TRUE selects a branch. FALSE and
UNKNOWN skip it. A simple CASE compares its selector with each match using SQL equality, so a
NULL selector does not match a NULL match value. Only the selected result is evaluated. If no arm
matches, CASE returns ELSE, or SQL NULL when ELSE is absent. Every result arm is statically type
checked, including unreachable arms. Nested CASE and function calls obey the same limits.

A filter retains rows only when its result is TRUE. These are SQL three-valued rules:

| Expression                                | Result          |
| ----------------------------------------- | --------------- |
| `NULL IS NULL` / `NULL IS NOT NULL`       | TRUE / FALSE    |
| Comparison with a NULL operand            | UNKNOWN         |
| `NOT NULL`                                | UNKNOWN         |
| `FALSE AND NULL` / `TRUE AND NULL`        | FALSE / UNKNOWN |
| `TRUE OR NULL` / `FALSE OR NULL`          | TRUE / UNKNOWN  |
| NULL input to IN, BETWEEN, LIKE or is_nan | UNKNOWN         |
| Nonmatching IN list containing NULL       | UNKNOWN         |
| Nonmatching NOT IN list containing NULL   | UNKNOWN         |

For example, both `region <> 'US'` and `NOT (region = 'US')` exclude null regions. Use
`region IS NULL OR region <> 'US'` to include them. A constant FALSE filter returns no rows.
All mask result arms must match the declared type. A mask that can return NULL, including an
unselected NULL arm or an omitted ELSE, requires a nullable target. Schema binding rejects such a
mask for a required column. Target conversion and context lookups evaluate only selected CASE
results and stop evaluating later conditions after a match.

#### Function Contract

`CURRENT_USER()` returns the non-null STRING name of the trusted effective subject. Context
values remain stable for a conversion.
`is_group_member('group')` returns BOOLEAN for exact flat membership in the current metalake.
An unknown group, unavailable subject or failed lookup is an error; an existing group without
the subject returns FALSE. Group names must be non-empty string literals. Nested group expansion
is unsupported.

`user_attribute('country')` and `request_attribute('client_id')` return
non-null STRING values from [configured OAuth claims](security/how-to-authenticate.md#read-restriction-attributes).
With OAuth enabled, `GET /configs` lists the permitted names under
`gravitino.authenticator.oauth.userAttributes` and `gravitino.authenticator.oauth.requestAttributes`.
Use the exact claim name as a nonblank string literal. Names and values are case-sensitive. Gravitino checks
every name against its list when creating or replacing policy content, even in unselected CASE branches.
At table load, only evaluated calls require values. Missing, blank, malformed, non-string or
oversized values (over 4096 UTF-8 bytes) fail the load. Implicit string-to-number conversions
are unsupported.

```sql
(country STRING) RETURNS BOOLEAN -> country = user_attribute('country')
```

```sql
(value STRING) RETURNS STRING -> CASE
  WHEN user_attribute('department') = 'HR' AND request_attribute('client_id') = 'hr-portal'
  THEN value ELSE mask_to_fixed_value(value) END
```

The experimental Iceberg REST server evaluates the mask condition for each request. A missing
client ID fails this load. A different authenticated client receives the fixed mask. Isolate
table caches by authenticated session and reload tables after changing credentials.

The predicate `is_nan(value)` accepts FLOAT or DOUBLE and preserves null input. Date parts
`year`, `month`, and `day` accept DATE or TIMESTAMP, return INTEGER and preserve null input.
Timestamp-with-timezone values use UTC; timestamps without timezone use their recorded calendar
fields. Dates use the proleptic Gregorian calendar. `month(order_date) = 3` means March in any year.

Mask function behavior is as follows; each call takes one compatible scalar argument and preserves
its input logical type:

| Function                                 | Input type                                    | Behavior                                                                                                                                |
| ---------------------------------------- | --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `mask_alphanum`                          | STRING                                        | ASCII digits become `n`; `(),.@-` are preserved; other Unicode code points become `x`                                                   |
| `show_first_4` / `show_last_4`           | STRING                                        | Preserve the first/last four code points and mask the remainder as above; strings of four or fewer code points are unchanged            |
| `mask_to_fixed_value`                    | STRING, numeric, BOOLEAN, DATE or TIMESTAMP   | Return `XXXXXXXX` for STRING, zero for numeric values, FALSE for BOOLEAN, or the epoch date/timestamp, including for null input         |
| `replace_with_null`                      | Any typed scalar                              | Return a typed null                                                                                                                     |
| `truncate_to_year` / `truncate_to_month` | DATE or TIMESTAMP                             | Truncate to the start of the year/month, using UTC for timestamps with time zone                                                        |
| `sha256_global` / `sha256_query_local`   | STRING, signed INTEGER, signed LONG or BINARY | Type-preserving SHA-256; the query-local variant prepends a cryptographically random salt of at least 16 bytes, shared within one query |

All masks except `mask_to_fixed_value` preserve null input. Hash input encoding is UTF-8 for
strings, little-endian two's-complement for signed integers, and raw bytes for BINARY. STRING
results are 64 lowercase hexadecimal characters; INTEGER/LONG results are the first four/eight
digest bytes interpreted as signed little-endian; BINARY results contain the complete 32-byte
digest. Separate queries require independent query-local salts.

#### Validation Boundary

ANTLR parses the complete stored definition, then an AST visitor builds separate typed operation
nodes. Static validation checks parameter/result declarations, unique names, available local
references, every CASE arm, operand types, allowlisted calls and arguments, exact literal ranges,
and source limits. Golden fixtures pin parsed ASTs and rejected-input diagnostics.

The parser does not execute expressions. The experimental converter binds every declared input
before selecting branches, checks exact schema types and mask nullability, snapshots the effective
subject, and caches trusted group lookups for a conversion. Any binding, translation or
capability error fails the governed load; an unsupported restriction never becomes an unrestricted
response.

#### Experimental Iceberg Conversion

Experimental Iceberg REST read restrictions require authorization to be enabled with
`gravitino.authorization.enable=true` and a policy dispatcher to be available. When a policy dispatcher
is available but authorization is disabled, the Iceberg REST service fails to start with an error
identifying the required configuration, even when no policy applies. In auxiliary mode, this also
aborts startup of the Gravitino server.

`is_group_member` uses group membership supplied by the authenticated principal; enabling
authorization does not populate these groups. An empty group list is valid and means that the user
is not a member of any group. Authenticators that do not supply groups, including `simple`, therefore
select the non-member branch of group-based policies, which may be unrestricted if the policy allows
it. The referenced group must still exist in Gravitino; an unknown group or an unresolved identity
causes the load-table request to fail.

When the experimental Iceberg REST read-restriction loader is enabled, load-table does not support
names containing `.` in the metalake, catalog, schema, table, or top-level column path. The
metadata-object API reserves `.` as a qualified-name separator, so a tag cannot be assigned
directly to such an object. The loader returns HTTP 400 for these names even when no policy is
assigned. A standalone service without a policy dispatcher does not perform policy resolution.

When the experimental Iceberg REST read-restriction loader resolves several row-filter policies
for one table, a filter that resolves to `true` adds no restriction and is ignored. Identical
effective filters are deduplicated. Distinct restrictive filters conflict and cause the load-table
request to fail; the loader does not combine them.

The current converter supports the following enforcement subset of the shared SQL grammar:

| SQL form                                                                 | Iceberg conversion                                                      |
| ------------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| Column and compatible literal/context scalar comparison                  | Bound field-ID predicate, preserving SQL NULL semantics                 |
| Boolean inputs, AND/OR/NOT and Boolean comparisons                       | Three-valued lowering; only TRUE retains a row                          |
| IN/NOT IN, BETWEEN/NOT BETWEEN, null tests, prefix LIKE and NaN tests    | Closed native predicates with explicit unknown handling                 |
| Searched/simple Boolean CASE and scalar CASE inside supported predicates | Ordered conditional lowering; false and unknown conditions fall through |
| `year(date_or_timestamp_column)`                                         | Iceberg year transform with calendar-year literal adjustment            |
| `month`/`day` on constant temporal values                                | Evaluated as scalar constants                                           |
| Mask returning its local input                                           | No projection, preserving the original selected column                  |
| NULL or `replace_with_null`                                              | Null projection on a nullable column                                    |
| One of the nine direct mask functions applied to the local input         | Corresponding Iceberg projection                                        |
| A literal equal to the target type's fixed mask value                    | Fixed-value projection                                                  |
| Mask CASE using conditions that resolve to constants after binding       | First matching compatible projection                                    |

General column-to-column comparisons, month/day extraction from row values, row-dependent mask
selection, composed mask calls and arbitrary literal mask values are not representable by the
current closed target and are rejected. An incompatible selected mask fails the table load. A SQL
mask parameter binds to the selected column by field ID, independently of its local name. Quoted
row-filter declarations match exact physical names; unquoted declarations match case-folded names
and reject ambiguous matches.

Source limits still apply. Conversion additionally bounds generated Iceberg expressions to 16384
nodes and depth 256, and bounds compilation work. This protects conditional lowering and
serialization independently of source width. Exceeding a target limit rejects the load. Closed
filters and mask projections are canonicalized deterministically for deduplication, conflict
checks and response ETags.

### Policy-to-Tag Associations

Each association connects one policy to one tag and stores a selector. The selector determines
whether that association contributes the policy to an object's lookup result.

| Selector     | When it matches                                                             |
| ------------ | --------------------------------------------------------------------------- |
| `ALL_VALUES` | The effective tag is present, including an assignment without a value.      |
| `TAG_VALUE`  | One of the effective tag assignment values equals the specified value.      |
| `TAG_VALUES` | Any effective assignment value equals any listed value (case-sensitive OR). |
| `EXPRESSION` | The bound tag is present and the boolean expression evaluates to true over the object's effective tags. |

A policy may be associated with multiple tags. Association listings show those direct relations
and their selectors, even if no object currently matches them. An object policy lookup returns each
matching policy once.

When adding a `TAG_VALUE` or `TAG_VALUES` association, Gravitino validates every value against the
tag's constraint in the same storage transaction as the association write. `NO_VALUE` tags reject
both named selector types; `ALLOWED_VALUES` tags accept only an exact, case-sensitive match.
Invalid values return HTTP 400. `ALL_VALUES` is valid for every constraint.

#### Expression Selector

`EXPRESSION` is an optional selector type for combining predicates across one or more effective
tags. Existing `ALL_VALUES`, `TAG_VALUE`, and `TAG_VALUES` selectors remain valid and require no
migration. Assuming the policy is bound to `classification`:

| Existing selector                                        | Equivalent expression                                                                |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| `{"type": "ALL_VALUES"}`                                 | `has_tag('classification')`                                                          |
| `{"type": "TAG_VALUE", "value": "pii"}`                  | `has_tag_value('classification', 'pii')`                                             |
| `{"type": "TAG_VALUES", "values": ["pii", "financial"]}` | `has_tag_value('classification', 'pii') OR has_tag_value('classification', 'financial')` |

For example, a masking policy bound to `classification` that applies to PII in either the `finance`
or `medical` domain uses:

```json
{
  "type": "EXPRESSION",
  "expression": "has_tag_value('classification', 'pii') AND (has_tag_value('domain', 'finance') OR has_tag_value('domain', 'medical'))"
}
```

**The bound tag must still be present.** Even an expression such as `has_tag('domain')` matches
through an association bound to `classification` only when the object has an effective
`classification` assignment. Only the bound tag determines the match source and `inherited` flag;
other referenced tags decide only whether the expression matches and add no extra priority in
nearest-level policy resolution.

##### Syntax and Quoting

Use double quotes for JSON keys and string values, including the outer `expression` field. Inside
the expression, enclose tag names and values in single quotes. Double a single quote to represent a
literal apostrophe: for example, the JSON string `"has_tag_value('owner', 'O''Brien')"` matches the
value `O'Brien`.

After JSON decoding, an expression must conform to the following EBNF grammar (double quotes below
delimit literal grammar tokens):

```ebnf
expression  ::= conjunction ("OR" conjunction)*
conjunction ::= primary ("AND" primary)*
primary     ::= "(" expression ")" | predicate
predicate   ::= "has_tag" "(" string ")"
              | "has_tag_value" "(" string "," string ")"
string      ::= "'" ([^'] | "''")+ "'"
```

- Function names (`has_tag`, `has_tag_value`) and logical operators (`AND`, `OR`) are
  case-insensitive.
- Whitespace separates adjacent words and is optional between other tokens.
- Tag names and values must be nonblank and match exactly (case-sensitive).
- `AND` binds more tightly than `OR`; parentheses override precedence.
- Negation (`NOT`) is not supported in v1.
- Expressions are limited to 4096 UTF-16 code units, parenthesis nesting depth 64, and 64
  predicates.

##### Predicate Semantics and Missing Assignments

Both predicates take the explicit tag name as their first argument, even when testing the bound
tag:

| Predicate                               | True when                                                                |
| --------------------------------------- | ------------------------------------------------------------------------ |
| `has_tag('domain')`                     | The object has an effective `domain` assignment, even with no values.    |
| `has_tag_value('domain', 'finance')`    | The object's effective `domain` assignment includes `finance`.           |

To require two values on the same tag, combine predicates with `AND`, for example
`has_tag_value('classification', 'pii') AND has_tag_value('classification', 'financial')`.

Assuming the bound tag is present and `domain` exists as a tag definition, `has_tag_value` returns
`false` for both an unassigned tag and a valueless assignment `[]`. Use `has_tag` to distinguish
them:

| Effective `domain`    | `has_tag('domain')` | `has_tag_value('domain', 'finance')` |
| --------------------- | ------------------- | ------------------------------------ |
| Unassigned            | `false`             | `false`                              |
| `[]`                  | `true`              | `false`                              |
| `["finance", "risk"]` | `true`              | `true`                               |
| `["medical"]`         | `true`              | `false`                              |

##### Table and Column Evaluation

An expression evaluated on a column sees the column's own tags plus inherited tags from its table,
schema, and catalog. An expression evaluated on a table sees the table's own tags plus inherited
tags from its schema and catalog, excluding tags assigned to its columns. For example, if only
`customers.email` is tagged `pii`, `has_tag('pii')` evaluates to `true` on `customers.email` and
`false` on `customers`.

##### Validation and Error Handling

When adding an `EXPRESSION` association, Gravitino validates syntax, limits, every referenced tag
(must exist in the same metalake and not be a reserved internal tag), and every `has_tag_value`
literal against that tag's value constraints (including values inside `OR` branches) in the same
storage transaction as the write. Expressions are stored and returned verbatim as submitted.

At resolution time, parse or evaluation errors — including a referenced tag whose definition no
longer exists — are isolated per affected association so unrelated policies are not disrupted:

- **Access control**: the broken association grants nothing.
- **Row filters and column masks**: fail closed and reject the affected read so data is never
  exposed without its intended restriction.

Tag value constraints are fixed at creation; the tag alteration API does not change them. This
validation applies when creating associations and does not rewrite existing associations.

A selector cannot be changed in place. Remove the policy-to-tag association and add it again with
the new selector. Removing an association leaves the policy, tag, and tag assignments intact.
Deleting a policy removes its associations.

Object policy lookup covers `CATALOG`, `SCHEMA`, `TABLE`, `VIEW`, `COLUMN`, `FILESET`, `TOPIC`,
`MODEL`, `SEMANTIC_MODEL`, and `FUNCTION`. This includes columns, which did not support direct
policy associations.
A tag assigned to a catalog or schema can therefore make its policies appear in descendant column
lookups. Because lookup does not filter by `supportedObjectTypes`, a policy whose content lists
only `TABLE` can still appear in a column lookup; consumers must enforce the intended scope.

A model version is not a metadata object type, so it cannot carry a tag or be used in a policy
lookup. Look up the policies of its model instead.

### Effective Tags and Inheritance

An object receives tags assigned directly to it and tags inherited from its metadata object
ancestors. Resolution starts at the object and walks upward, so the nearest assignment of a tag
name wins, including its assignment values. A direct assignment therefore overrides every
ancestor, and a schema assignment overrides the same tag assigned on its catalog for the schema's
descendants. Tag names themselves are flat; tags do not inherit from other tags.

For example, a catalog with `data_domain=finance` gives its tables that effective assignment.
A table assigned `data_domain=risk` instead uses `risk`, so a policy associated with
`TAG_VALUE("finance")` no longer matches the table. `ALL_VALUES` still matches because the
tag is present.

Object policy lookup is read-only. To change its result, update the policy or its enabled state,
change a policy-to-tag association, or change a tag assignment on the object or an ancestor.
With `details=true`, the lookup includes an `inherited` field. It is `true` when the policy
matches only through an inherited tag.

### Enabled State

Disabling a policy preserves the policy and its tag associations, but excludes it from object
policy lookup. Policy and association listings still show it. Enabling it makes matching object
lookups include it again.

## Tag-Based Access Control

An enabled `system_access_control` policy grants its listed privileges to callers whose active
roles include any of its `applicableRoles`. Associate the policy with a tag: every object whose
effective tag matches the association selector receives those grants, in addition to its RBAC
grants. A policy does not assign a role to a user; the user must already hold an applicable role,
directly or through a group.

### Enable Tag-Based Authorization

Tag-based authorization is off by default. With the built-in authorizer, add the following to
`conf/gravitino.conf` and restart the server. Configure service administrators as described in the
[Access Control quick start](./security/access-control.md#quick-start).

```properties
gravitino.authorization.enable = true
gravitino.authorization.tagBasedAuthorization.enabled = true
```

When the tag-based flag is `false`, access-control policies and their associations can still be
managed, but they confer no privileges. The flag controls the built-in authorizer; a custom
authorizer must implement tag-based evaluation itself.

Tag-based grants supplement RBAC allows. An explicit RBAC deny still wins, including denies in
roles excluded by active-role narrowing. Tags cannot confer ownership or administrative privileges
such as `MANAGE_GRANTS`, or traversal privileges such as `USE_CATALOG` and `USE_SCHEMA`. Grant
traversal privileges separately: a table's `SELECT_TABLE` policy alone does not authorize loading
the table. Tags assigned to a column do not grant privileges on its table.

### Example: Allow Analysts to Read Certified Tables

Assume the metalake `test`, the role `analyst`, the tag `certified`, and the table
`lakehouse.finance.orders` already exist. The `certified` tag must have the `NO_VALUE` constraint,
since this example assigns it without a value. Set `"allowedValues": []` when
[creating the tag](./manage-tags-in-gravitino.md#create-a-tag-with-a-value-constraint).
Use an administrator identity with the permissions
described in [Managing Access-Control Policies](./security/access-control.md#managing-access-control-policies).
Supply the authentication headers required by your deployment with these requests.

Create the policy:

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "name": "certified_read",
  "policyType": "system_access_control",
  "enabled": true,
  "content": {
    "privileges": ["SELECT_TABLE"],
    "applicableRoles": ["analyst"]
  }
}' http://localhost:8090/api/metalakes/test/policies
```

Associate it with the tag and assign the tag to the table:

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"selector": {"type": "ALL_VALUES"}}' \
  http://localhost:8090/api/metalakes/test/tags/certified/policies/certified_read

curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"tagsToAdd": ["certified"]}' \
  http://localhost:8090/api/metalakes/test/objects/table/lakehouse.finance.orders/tags
```

A caller holding the active role `analyst` now receives `SELECT_TABLE` on the table, subject to
RBAC denies and the usual traversal checks. Assigning `certified` to a schema or catalog also
covers descendants through tag inheritance. Use a `TAG_VALUE` selector to restrict the association
to one effective assignment value; the [nearest assignment of the same tag](#effective-tags-and-inheritance)
determines which values match. Disabling the policy removes its grants without deleting the tag
or association, and leaves independent RBAC grants in place.

Both content lists must be non-empty. Permitted privileges are `SELECT_TABLE`, `MODIFY_TABLE`,
`PROBE_TABLE_LIKE`, `SELECT_VIEW`, `READ_FILESET`, `WRITE_FILESET`, `CONSUME_TOPIC`, `PRODUCE_TOPIC`,
`USE_MODEL`, `EXECUTE_FUNCTION`, `USE_SEMANTIC_MODEL`, and `USE_ONTOLOGY`. Applicable roles must exist
in the same metalake. A referenced role cannot be deleted until it is removed from every
access-control policy that names it, including disabled policies.

Before associating an access-control policy with an existing tag, review where that tag is already
assigned and where it is inherited: the association can grant access to all matching objects at
once. Restrict who may apply sensitive tags; see
[Managing Access-Control Policies](./security/access-control.md#managing-access-control-policies).

## Managing Policies

The UI supports policy lifecycle operations such as creating custom policies, editing their
content, and changing their enabled state. Use the REST API or Java client to manage
policy-to-tag associations and to read the resulting object policies. The
[Manage Policies](./manage-policies-in-gravitino.md) guide has requests and examples.
Creating a policy also creates its server-managed hidden tag and policy-to-tag relation
in the same metadata transaction. The hidden tag starts without object assignments, so creating
a policy does not apply it to any object. Renaming or updating the policy preserves this tag;
deleting the policy removes it and its assignments in the same transaction.
Hidden tags participate in policy resolution but do not appear in ordinary tag listings.
Tag API requests for hidden tags return not-found, and hidden tags cannot receive owners or user grants.
Deleting their policy also removes any existing ownership and grant rows for the hidden tag.
Internal tags use the `gravitino_hidden_{policyId}` name. The `gravitino_hidden_` prefix,
including alternate casing, determines visibility and is reserved for internal use. REST tag
creation and rename requests cannot use this prefix. Other names, including the generic `reserved_`
prefix, remain available to users.
The internal binding operation loads the policy's existing hidden tag and writes the tag-to-object
assignment. Endpoint validation and the transaction belong to the relation operation. It does not
inspect or modify policy-to-tag relations. Updating or overwriting an existing policy does not
create a missing hidden tag.

Do not run old and new server versions together after internal policy tags have been created:
old servers do not recognize the internal name prefix and can expose or modify these tags.
Historical direct object policy associations must be converted with the offline migration tool
before starting the new server. See [Migration Guide](./migration-guide.md#offline-policy-binding-migration).

When authorization is enabled, a metalake owner can bind or unbind a policy-to-tag association.
Other callers need ownership or `APPLY_TAG` on the tag or metalake, and ownership or `APPLY_POLICY`
on the policy or metalake, to unbind any policy or to bind a policy other than an access-control
policy.

Binding an access-control policy additionally requires metalake `MANAGE_GRANTS`; the tag-side
check accepts ownership, `VIEW_TAG`, or `APPLY_TAG` on the tag or metalake. The policy-side check
still requires ownership or `APPLY_POLICY` on the policy or metalake. See
[Managing Access-Control Policies](./security/access-control.md#managing-access-control-policies).

Object policy reads also respect the caller's access to the returned policies. `VIEW_TAG` and
`VIEW_POLICY` allow reading tags and policies; `APPLY_TAG` and `APPLY_POLICY` also allow reads.
