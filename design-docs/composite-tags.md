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

# Design of Composite Tags in Gravitino

---

## Summary

A **composite tag** is a tag defined by a boolean expression over other tags. Users never assign it.
Gravitino computes it for each object from the tags the object already has or inherits.

```text
finance_safe := data_domain = "finance" AND certified = "true" AND NOT pii = "true"
finance_pii  := data_domain = "finance" AND pii = "true"
```

Policies bind to a composite tag like any other tag, so every policy type can use the same rule:

```text
 Assigned tags             Composite tags             Policies
 (set on objects)          (computed)                 (bound to a tag)

 data_domain ──┐
 certified   ──┼────────►  finance_safe  ──────────►  finance_read  (access control)
 pii         ──┤
               └────────►  finance_pii   ─────┬────►  mask_pii      (column mask)
                                              └────►  filter_pii    (row filter)
```

The expression is defined **once, on the tag**, not on each table. A new table gets the composite tag
as soon as its assigned and inherited tags satisfy the expression.

---

## Background

An object's **effective tags** are its own tags plus those inherited from its ancestors; the nearest
assignment of a tag name wins (see [tag-assignment-values.md](tag-assignment-values.md)). A policy is
bound to a tag with a `selector` that checks the tag's values (see
[policy-on-tag.md](policy-on-tag.md)).

A policy applies when **any** of its bindings matches. This causes three problems:

1. **Conditions cannot be combined**: "finance **and** certified" and "finance **and not** PII" cannot
be expressed. Binding a policy to both tags means "finance **or** certified".
2. **The workaround does not scale**: Users can create a tag such as `finance_safe` and assign it by
hand, but it must be updated on every object whenever another tag changes.
3. **Rules are not shared**: Access control, row filter, column mask, and maintenance policies often
need the same condition, but there is no single place to define it.

---

## Goals

1. **Boolean Conditions**: A composite tag supports `AND`, `OR`, `NOT`, parentheses, value equality
(`tag = "value"`), and tag presence (`tag`).
2. **Define Once, Use Anywhere**: Any policy type can bind to a composite tag, with no change to
policy content.
3. **No Manual Assignment**: Composite tags are always computed from current effective tags.
4. **Inheritance-Aware**: Assigned and inherited tags can be combined in one expression.
5. **Safe on Failure**: An expression that cannot be evaluated never exposes data, for policies that
grant access and for policies that restrict it.
6. **Backward Compatibility**: Existing tags, bindings, and policies behave as they do today.

---

## Non-Goals

1. **Expressions on Individual Objects**: Tables carry tags, not expressions. See
[Option C](#option-c-expression-on-each-object-rejected).
2. **Nested Composite Tags**: An expression can reference assigned tags only. This avoids cycles and
evaluation ordering.
3. **Composite Tags That Match Untagged Objects**: `NOT pii = "true"` alone is rejected, because it
would attach policies to every untagged object.
4. **Values on Composite Tags**: A composite tag is either present or absent.
5. **Other Operators**: Numeric comparison, regex, and substring matching are excluded because tag
values are exact-match strings.
6. **New Policy Enforcement**: This design decides which policies apply to an object. How each policy
type is enforced does not change.
7. **Assigning Composite Tags to Objects (Phase 1)**: Composite tags are only computed in Phase 1. See
[Later Phase](#9-later-phase-assigning-composite-tags-to-objects).

---

## Solution Investigations

| Option | Where the rule lives | Works for every policy type | Rule is reusable | Schema change | Decision |
|---|---|---|---|---|---|
| **A** | On a composite tag | Yes | Yes | One column | **Preferred** |
| **B** | In each policy's `content` | Only types that add the field | No, copied per policy | None | Rejected |
| **C** | On each object | Yes | No, copied per object | New storage | Rejected |
| **D** | On a composite tag that is also assigned to objects | Yes | Yes | One column | Later phase |

### Option A: Composite Tag (Preferred)

- **Pros:**
  - The rule has one name, and one binding shows the complete condition.
  - Policy content and the binding API do not change.
- **Cons:**
  - One edit affects every policy bound to the tag. The authorization rules below cover this.
  - Composite tags have no assignment rows, so they must be loaded and evaluated during resolution.
- **Decision:** Preferred because one definition serves every policy type.

### Option B: Expression in Policy Content (Rejected)

Add an optional `tagExpression` field to the policy. Existing bindings find candidate policies, and the
expression then decides whether each one applies:

```json
"content": {
  "privileges": ["SELECT_TABLE"],
  "applicableRoles": ["analyst"],
  "tagExpression": "data_domain = \"finance\" AND certified = \"true\""
}
```

- **Pros:** Needs no schema change, and the whole rule is visible in the policy.
- **Cons:** Users need both an expression and a binding, and the binding shows only one of the tags
involved. Each policy type must add the field, and policies that share a rule keep separate copies.
- **Decision:** Rejected because the rule cannot be shared across policies or policy types.

### Option C: Expression on Each Object (Rejected)

- **Pros:** The rule is visible on the table it affects.
- **Cons:** The rule is repeated on every table, and a new table is not covered until someone adds it.
Anyone who can edit the table's expression can change which policies apply to it.
- **Decision:** Rejected because composite tags give the same result without per-object copies.

### Option D: Composite Tag Assigned to Objects (Later Phase)

Define the expression on the tag as in Option A, but check it only on objects where the tag is assigned.

- **Pros:** A rule can be limited to part of the metalake or rolled out gradually, and the assignment is
visible on the object.
- **Cons:** Each rule needs both an expression and correct assignments. A missed assignment is unsafe for
policies that restrict access: PII columns are not masked even when they are tagged `pii = "true"`.
- **Decision:** Deferred to a [later phase](#9-later-phase-assigning-composite-tags-to-objects), because
Option A is safer by default and assignment can be added on top of it.

---

## Proposal

### 1. Expression Language

```ebnf
expression    := or_expr EOF
or_expr       := and_expr ( "OR" and_expr )*
and_expr      := unary_expr ( "AND" unary_expr )*
unary_expr    := "NOT" unary_expr | "(" or_expr ")" | predicate
predicate     := tag_ref ( "=" quoted_string )?
tag_ref       := bare_ident | quoted_string
bare_ident    := [A-Za-z0-9_.-]+
quoted_string := '"' ( [^"\\] | '\"' | '\\' )* '"'
```

| Aspect | Rule |
|---|---|
| Precedence | `(...)`, then `NOT`, then `AND`, then `OR` |
| Keywords | Uppercase `AND`, `OR`, `NOT` only. Lowercase `and`/`or`/`not` are bare tag names; quote an uppercase keyword used as a tag name: `"AND"` |
| Case sensitivity | Tag names and values are exact, case-sensitive strings |
| `tag` | True if the tag is present, with or without a value |
| `tag = "value"` | True if the tag is present and **any** of its assigned values matches exactly (for multi-value tags, `NOT tag = "value"` is false if any assigned value matches) |
| Missing tag | Not an error: `tag` and `tag = "value"` are false, so `NOT` makes them true |
| Limits | 2048 characters, 128 tokens, nesting depth 16, 32 distinct tags |

An expression is rejected with `400 Bad Request` if it:

- has invalid syntax, a blank value (`tag = ""`), or exceeds a limit;
- references a tag that does not exist, is reserved (`HiddenPolicyTag`), or is a composite tag;
- compares a value that violates the referenced tag's `allowedValues` constraint (including any `tag = "value"` predicate on a no-value tag with `allowedValues = []`); or
- is true for an object with no tags, such as `NOT pii`.

The last check guarantees that at least one referenced tag is present whenever a composite tag is
true.

### 2. Evaluation

Each composite tag is evaluated once per object, against that object's effective tags. It is not
inherited: a child is evaluated again with its own effective tags.

```text
catalog: lakehouse
├── schema: finance            data_domain = "finance"
│     ├── table: orders        certified = "true"
│     ├── table: customers     certified = "true", pii = "true"
│     └── table: temp          (no tags)
└── schema: sales              (no tags)
      └── table: leads         certified = "true"
```

| Object | Effective tags | `finance_safe` | `finance_pii` |
|---|---|---|---|
| `finance` | `data_domain=finance` | No | No |
| `orders` | `data_domain=finance`, `certified=true` | **Yes** | No |
| `customers` | `data_domain=finance`, `certified=true`, `pii=true` | No | **Yes** |
| `temp` | `data_domain=finance` | No | No |
| `leads` | `certified=true` | No | No |

Columns work the same way. If only column `orders.email` has `pii = "true"`, it inherits
`data_domain = "finance"` and gets `finance_pii`, while the `orders` table does not. Column tags never
affect the table.

#### `NOT` and Missing Tags

`NOT pii = "true"` is also true when nobody has tagged the object, so an untagged table that contains
PII would still get `finance_safe`. For sensitive data, require an explicit value instead:

```text
data_domain = "finance" AND certified = "true" AND pii = "false"
```

### 3. Data Model

`tag_meta` gets one nullable column. `NULL` means an ordinary, assigned tag.

```sql
ALTER TABLE `tag_meta` ADD COLUMN `expression` MEDIUMTEXT DEFAULT NULL
    COMMENT 'composite tag expression, NULL for an assigned tag';
```

| Table | Change | Content for `finance_safe` |
|---|---|---|
| `tag_meta` | New `expression` column | One row holding the expression |
| `tag_relation_meta` | None | No rows, because it is never assigned |
| `policy_tag_relation_meta` | None | One row per bound policy, with selector `{"type":"ALL_VALUES"}` |
| `policy_version_info` | None | Nothing |

`TagMetaService` adds a dedicated query for live composite tags in a metalake that have at least one
live row in `policy_tag_relation_meta`, so policy resolution does not scan ordinary tags or unbound
composite tags.

### 4. API Changes

#### Changed API: `POST /api/metalakes/{metalake}/tags`

**Old behavior:** Creates an ordinary tag with optional `allowedValues` and `properties` (including
`multiValue`).

**New behavior:** Adds an optional `expression` field to create a composite tag. Creation is gated by
`gravitino.tag.composite.enabled` (default `false`); requests with `expression` return `400 Bad Request`
when disabled. `expression` cannot be combined with `allowedValues` or `properties.multiValue = "true"`.

**Migration impact:** None for existing callers.

| Field | Type | Required | Description |
|---|---|---|---|
| `name` | `string` | yes | Unchanged |
| `comment` | `string` | no | Unchanged |
| `properties` | `map` | no | Unchanged. `multiValue = "true"` cannot be combined with `expression` |
| `allowedValues` | `string[]` | no | Unchanged. Cannot be combined with `expression` |
| `expression` | `string` | no | **New.** Makes this a composite tag |

```json
POST /api/metalakes/prod/tags
{
  "name": "finance_safe",
  "comment": "Certified finance data without PII",
  "expression": "data_domain = \"finance\" AND certified = \"true\" AND NOT pii = \"true\""
}
```

**Response:** `200 OK` with the tag, including `expression`. Get and list responses include it too.

#### Changed API: `PUT /api/metalakes/{metalake}/tags/{tag}`

**Old behavior:** Supports rename, comment, property, and allowed-value updates.

**New behavior:** Adds an `updateExpression` update for composite tags:

```json
PUT /api/metalakes/prod/tags/finance_safe
{
  "updates": [
    {
      "@type": "updateExpression",
      "newExpression": "data_domain = \"finance\" AND certified = \"true\" AND pii = \"false\""
    }
  ]
}
```

- An ordinary tag cannot become composite, or the reverse.
- `addAllowedValues` and setting `properties.multiValue = "true"` on a composite tag are rejected with
  `400 Bad Request`.
- Renaming a composite tag itself is allowed (policy bindings reference `tag_id`). Renaming an ordinary
  tag that an expression references is rejected with `409 Conflict`, naming the composite tags that use
  it.

**Migration impact:** None for existing callers.

#### Other Tag Operations

| Operation | Behavior with composite tags |
|---|---|
| Assign to or remove from an object | Rejected with `400 Bad Request` in Phase 1 |
| `POST /tags/{tag}/policies/{policy}` | Allowed with the `ALL_VALUES` selector only |
| `GET /tags/{tag}/objects` | Rejected with `400 Bad Request`, because matching objects are computed and not stored |
| `GET /objects/{type}/{fullName}/tags` | Returns assigned tags only in Phase 1 |
| `GET /objects/{type}/{fullName}/tags/{tag}` | Returns `404 Not Found` in Phase 1 |
| `GET /objects/{type}/{fullName}/policies` | Includes policies selected through composite tags |
| `DELETE /tags/{tag}` on a referenced ordinary tag | Rejected with `409 Conflict`; the error names the composite tags that use it |
| `DELETE /tags/{tag}` on a composite tag | Allowed (subject to Section 7 authorization checks); removes its policy bindings |

#### Java API

```java
// Tag: empty for an ordinary tag
default Optional<String> expression() {
  return Optional.empty();
}

// TagChange
static TagChange updateExpression(String newExpression);

// TagOperations, alongside the existing createTag overloads
default Tag createCompositeTag(
    String name, String comment, Map<String, String> properties, String expression)
    throws TagAlreadyExistsException {
  throw new UnsupportedOperationException("Creating composite tags is not supported");
}
```

The Python client gets the equivalent methods.

### 5. User Process

1. **Create ordinary tags**: `data_domain`, `certified`, and `pii`.
2. **Assign them** to schemas, tables, and columns.
3. **Create composite tags** `finance_safe` and `finance_pii`.
4. **Create policies**. Their content does not mention tags:
   ```json
   POST /api/metalakes/prod/policies
   {
     "name": "finance_read",
     "policyType": "system_access_control",
     "enabled": true,
     "content": { "privileges": ["SELECT_TABLE"], "applicableRoles": ["analyst"] }
   }
   ```
5. **Bind each policy** to a composite tag:
   ```json
   POST /api/metalakes/prod/tags/finance_safe/policies/finance_read
   { "selector": { "type": "ALL_VALUES" } }
   ```
6. **Check the result** with
`GET /api/metalakes/prod/objects/TABLE/lakehouse.finance.orders/policies`, which returns
`finance_read`.

Adding a masking policy later needs only a new policy bound to `finance_pii`. No tag or table changes.

### 6. Implementation Process

#### Resolution

Composite tags are evaluated in `ObjectPolicyResolver`, which every policy consumer already uses.
`EffectiveTagResolver` still returns assigned tags only, so its other consumer, domain membership, is
not affected.

```text
ObjectPolicyResolver
  │
  ├─ 1. EffectiveTagResolver: get the object's effective tags
  │        none -> no policies (unchanged)
  ├─ 2. Load bound composite tags and index by referenced tag     <- new
  ├─ 3. Evaluate candidate composite tags for this object         <- new
  ├─ 4. Load policies bound to any matched tag
  └─ 5. Check selectors and return enabled policies
```

- **Caching and indexing**:
  - In the authorization path (`resolve(metalake, target, context)`), bound composite tags are loaded
    and parsed once per request via a new cache slot on `AuthorizationRequestContext`. In the bulk path
    (`resolve(metalake, List<MetadataObject>)`), they are loaded and parsed once per call. Single-object
    calls (`resolve(metalake, object)`) load them once for that call.
  - Loaded composite tags are indexed in memory by referenced tag name (`tagName -> composite tags`).
    Because every valid composite tag requires at least one referenced tag to be present, an object only
    evaluates composite tags that reference at least one of its effective tags, avoiding
    `O(objects * all composite tags)` work during list filtering.
- **Reported source**: For a composite tag, `Match.sources()` contains the objects that supplied the
  present referenced tags from predicates that contributed to the true result (for example, in
  `a = "1" OR b = "2"`, an object with `a = "1"` from its schema and `b = "999"` on the table reports
  only the schema, not the table). The match is `inherited` only if all contributing tags are inherited.
  Because `ResolvedTag` currently carries a single `source`, `ObjectPolicyResolver.selectMatches` is
  extended to accept multiple contributing sources per composite tag match.
- **Maintenance policies**: The maintenance scheduler picks the policy whose source is nearest to the
  table. A composite tag therefore counts at the level of its nearest contributing tag: `finance_safe`
  counts as table-level on `orders`, because `certified` is set there.

#### Failure Handling

Policies can grant access or restrict it, so treating a failed expression as "not matched" is unsafe:
a column mask would silently disappear.

- **Policy resolution (`ObjectPolicyResolver`)**: Only composite tags with bound policies are loaded, so
  an unbound composite tag with a corrupted expression cannot affect resolution. If a bound composite
  tag's expression cannot be parsed or evaluated, `ObjectPolicyResolver` **throws an error** naming the
  composite tag so consumers of row filters and column masks reject the read (fail closed).
- **Access control (`TagAuthorizationAdapter`)**: `TagAuthorizationAdapter` only evaluates granting
  `system_access_control` policies. Because `matchTagPolicy` currently does not catch `RuntimeException`,
  it must catch evaluation errors from `ObjectPolicyResolver`, log the error naming the composite tag,
  and return no grant (`Optional.empty()`). That way non-RBAC reads are denied (`403`) rather than
  failing with HTTP `500`, while access already granted by a role is unaffected.

The trade-off is that one unreadable **bound** expression fails policy resolution for tagged objects in
the metalake. Validation on write makes this unlikely, and the error names the composite tag so an
administrator can fix it.

#### Consistency

Creating or changing an expression, and renaming or deleting a tag it references, must be serialized
inside the database transaction to prevent write skew under `REPEATABLE READ` / `READ COMMITTED`:

- **Create / update composite tag**: Lock each referenced ordinary tag row in `tag_meta`
  (`SELECT ... FOR SHARE` / `FOR UPDATE`) in deterministic ID order within the transaction, verify they
  still exist and are not composite, then insert or update the composite tag.
- **Rename / delete ordinary tag**: Lock the target tag row in `tag_meta` (`SELECT ... FOR UPDATE`)
  within the transaction, then verify no live composite tag in the metalake references it before
  committing.

### 7. Access Control

This section covers `system_access_control` policies. They are enforced only when
`gravitino.authorization.tagBasedAuthorization.enabled` is `true` (default `false`).

#### How a Read Is Authorized

Today, `TagAuthorizationAdapter` combines role-based access (RBAC) with tag policies for each privilege
check. Composite tags add one step, marked `NEW`. The order of checks does not change.

```text
              analyst requests SELECT_TABLE on lakehouse.finance.orders
                                      │
                                      ▼
                     ┌─────────────────────────────────┐
                     │ RBAC: is there a DENY on the    │── yes ──►  DENIED
                     │ table or any of its ancestors?  │            (a tag cannot override it)
                     └────────────────┬────────────────┘
                                      │ no
                                      ▼
                     ┌─────────────────────────────────┐
                     │ RBAC: does a role grant         │── yes ──►  ALLOWED
                     │ SELECT_TABLE?                   │            (tags are not checked)
                     └────────────────┬────────────────┘
                                      │ no
                                      ▼
                     ┌─────────────────────────────────┐
                     │ Get effective tags              │   data_domain = "finance" (schema)
                     │                                 │   certified   = "true"    (table)
                     └────────────────┬────────────────┘
                                      ▼
                     ┌─────────────────────────────────┐
                     │ NEW: evaluate composite tags    │   finance_safe = true
                     │                                 │   finance_pii  = false
                     └────────────────┬────────────────┘
                                      ▼
                     ┌─────────────────────────────────┐
                     │ Get policies bound to any of    │   finance_safe -> finance_read
                     │ these tags                      │
                     └────────────────┬────────────────┘
                                      ▼
                     ┌─────────────────────────────────┐
                     │ Does a policy list SELECT_TABLE │── yes ──►  ALLOWED
                     │ and one of the caller's active  │
                     │ roles?                          │── no ───►  DENIED
                     └─────────────────────────────────┘
```

The diagram shows the logical order; the code checks RBAC allow before deny, with the same result.

The outcome for an `analyst` depends on both RBAC and the tags:

| Table | RBAC for `SELECT_TABLE` | `finance_safe` | Result | Reason |
|---|---|---|---|---|
| `orders` | None | Yes | **Allowed** | `finance_read` grants it |
| `orders` | Deny | Yes | Denied | An RBAC deny always wins |
| `customers` | None | No | Denied | Nothing grants it |
| `customers` | Allow | No | **Allowed** | RBAC grants it. A false composite tag does not block access |

As the last row shows, `NOT pii = "true"` only withholds this policy's grant. To block PII data for
users who already have access through a role, use an RBAC deny.

The following rules also stay the same:

- **Traversal**: The caller still needs `USE_CATALOG` and `USE_SCHEMA` through RBAC. A tag cannot grant
them.
- **Privileges**: Only the privileges in `AccessControlContent.PERMITTED_PRIVILEGES` can be granted
through a tag.
- **Listing**: List filtering uses the same check, so a table that becomes readable through a composite
tag also appears in listings.
- **Freshness**: Tags and policies are cached only within a request. A change to a tag or an expression
applies to the next request.

#### Who Can Change Access

| Operation | Authority today | With composite tags |
|---|---|---|
| Create a tag | Metalake owner or `CREATE_TAG` | Same. An unbound composite tag grants nothing |
| Create an access-control policy | `CREATE_POLICY` and `MANAGE_GRANTS` | Same |
| Bind an access-control policy to a tag | Rights on the tag and the policy, and `MANAGE_GRANTS` | Same |
| Alter a tag | Metalake owner or tag owner | Same, except as below |
| Change an expression bound to an access-control policy | Not applicable | **New check:** tag owner and `MANAGE_GRANTS` |
| Change an expression or delete a composite tag bound to another policy (e.g., mask or row filter) | Not applicable | **New check:** tag owner and policy-binding rights (`POLICY::OWNER \|\| ANY_APPLY_POLICY`) on each bound policy |
| Assign or remove a tag on an object | Tag owner or `APPLY_TAG`, and access to the object | Same |

A metalake owner can perform every operation. The new checks are needed because an expression decides
which objects a policy reaches: without them, a tag owner could widen
`data_domain = "finance" AND certified = "true"` to `data_domain = "finance"` to open every finance
table to an access-control policy's roles, or narrow/delete a composite tag bound to a column mask or
row filter to silently strip that restriction. Because `TagOperations.alterTag` and `deleteTag`
currently check only `METALAKE::OWNER || TAG::OWNER`, these checks are enforced through new
`AuthorizationRequest` executors (following the pattern of `AlterPolicyAuthorizationExecutor`).

#### How Tag Changes Affect Access

An administrator who binds an access policy to a tag delegates its use to anyone who can apply that
tag. This is the existing decision in
[tag-based-access-control.md](tag-based-access-control.md#oq-4--authority-to-confer-access-through-a-tag).
With a composite tag, the delegation covers anyone who can apply **any** tag in the expression:

| Change | Effect on `finance_safe` | Effect on `analyst` |
|---|---|---|
| Add `certified = "true"` to `temp` | Becomes true | Gains access |
| Remove `certified` from `orders` | Becomes false | Loses access |
| Add `pii = "true"` to `orders` | Becomes false | Loses access |
| **Remove** `pii` from `customers` | Becomes true | **Gains access** |
| Set `pii = "false"` on a table that inherits `pii = "true"` | Can become true | **Can gain access** |

The last two rows are new: with `NOT`, removing or overriding a tag can grant access. Before binding an
access policy, administrators should review who can apply each tag in the expression, especially tags
used with `NOT`.

### 8. Backward Compatibility and Rollout

| Scenario | Behavior |
|---|---|
| Existing tags and policies | Unchanged; `expression` is `NULL` |
| Older clients | Both the Java client (`ObjectMapperProvider` disables `FAIL_ON_UNKNOWN_PROPERTIES`) and the Python client (`TagDTO` uses `@dataclass_json` with default `Undefined.EXCLUDE`) ignore the unknown `expression` field in tag responses; unit tests should lock in both |
| Mixed-version servers | An older server ignores composite tags, so it would **not apply masks or row filters** bound to them. Creation is disabled by default (`gravitino.tag.composite.enabled = false`) and enabled only after every server is upgraded |
| Downgrade | Unbind restrictive policies from composite tags, or rebind them to ordinary tags, first |

### 9. Later Phase: Assigning Composite Tags to Objects

Phase 1 checks a composite tag everywhere in the metalake. A later phase can let users assign it to a
catalog, schema, or table to limit where it is checked. The assignment says **where** to check the
expression, and the expression says **whether** the tag applies:

```text
schema finance        finance_safe assigned here
  ├── orders          expression is true   -> finance_safe applies
  ├── customers       expression is false  -> finance_safe does not apply
  └── new_table       checked automatically
schema sales          not assigned         -> expression is not checked
```

The later phase should follow these rules:

1. **The expression always decides**: An assignment never makes a composite tag true. Otherwise, a table
tagged `pii = "true"` could still be treated as `finance_safe`.
2. **The assignment is inherited, but the result is not**: Assigning the tag to a schema covers its
current and future tables. Each table is still evaluated with its own effective tags.
3. **Assignment is an explicit setting on the tag**: The default stays "applies everywhere". Assigning a
tag must not change this setting, because that would silently stop its policies from applying to all
other objects.
4. **Limiting a tag needs authorization**: Switching a tag to "only where assigned", or removing an
assignment, can remove a mask or row filter. Both need the same checks as changing the expression.

Until then, a rule can be limited by adding an ordinary tag to its expression, for example
`rollout = "phase1" AND data_domain = "finance" AND pii = "true"`.
