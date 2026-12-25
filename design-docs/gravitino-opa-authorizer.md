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

# Design of an Open Policy Agent Authorizer in Gravitino

## Background

Gravitino decides metadata access through `GravitinoAuthorizer`. The implementation is chosen with `gravitino.authorization.impl`, and two ship today:

| Implementation | Behavior |
|---|---|
| `JcasbinAuthorizer` (default) | Evaluates Gravitino roles, ownership, explicit denies and, optionally, tag policies |
| `PassThroughAuthorizer` | Allows everything; intended for migration |

Organizations that already keep access rules in [Open Policy Agent](https://www.openpolicyagent.org/) (OPA) cannot use them here. They must copy those rules into Gravitino roles and keep both in sync. Users asked for OPA support in [discussion 7161](https://github.com/apache/gravitino/discussions/7161) and [discussion 12034](https://github.com/apache/gravitino/discussions/12034). Apache Polaris and Unity Catalog 0.8.0 both include an OPA authorizer.

The interface is pluggable, but calling OPA from `authorize()` and `deny()` alone would be unsafe and slow.

**Problem 1: parent checks can bypass a policy.** Gravitino expands `ANY_SELECT_TABLE` into a check at every scope:

```text
(allow at METALAKE || CATALOG || SCHEMA || TABLE) && !(deny at METALAKE || CATALOG || SCHEMA || TABLE)
```

That suits stored grants, which are attached to a scope. A policy engine is instead asked a question about an object. Consider this reasonable rule:

```rego
allow if { input.action == "SELECT_TABLE"; not startswith(input.resource.name, "restricted_") }
```

It is true for the metalake, because the metalake's name does not start with `restricted_`. The expression then allows every table, including the restricted ones.

**Problem 2: one request becomes many calls.** These counts come from following the current expressions with short-circuiting and the per-request decision cache:

| Request | Authorizer calls today |
|---|---|
| Load one table, privileges granted on the catalog, schema and table | 22, including 4 ownership checks |
| List 1,000 tables without a parent-scope shortcut | 3,009 |

These are cheap in memory. As sequential HTTP calls they are not.

**Problem 3: an authorizer outage looks like missing data.** `MetadataAuthzHelper.doFilter` logs an authorizer exception and drops the object. If OPA were down, a list request would return `200 OK` with an empty or partial result. A point request would return a generic `500`.

---

## Goals

1. **OPA decisions**: With the OPA authorizer enabled, OPA decides every privilege and ownership check on catalogs, schemas, tables, views, filesets, topics, models, functions, semantic models, tags, policies, jobs and ontologies.
2. **Target-only questions**: OPA is asked about the object being accessed, with its parents as context. An answer about a parent never grants access to a child, except for ownership.
3. **Bounded calls**: Loading one table through the Gravitino REST API needs one OPA request. Listing 1,000 tables needs at most 7 at the default batch size.
4. **Visible failure**: If OPA cannot give a valid decision, point and list requests both fail with `503`. Neither grants access nor returns a partial list.
5. **No change by default**: `JcasbinAuthorizer` returns the same decisions as before.

## Non-Goals

1. **Row filters and column masks**: These need enforcement in the reader. Tag-based read restrictions cover that work separately.
2. **Engine and storage enforcement**: OPA decisions are not pushed to Ranger, engines or object storage. Existing authorization pushdown is unchanged.
3. **Combining OPA with Gravitino grants**: Two decision makers need conflict rules. Policies can read a caller's Gravitino roles instead.
4. **Users unknown to Gravitino**: Callers must still be added to the metalake, because ownership and roles refer to stored users.
5. **Managing policies**: Gravitino does not upload, edit or version Rego.
6. **Other policy engines**: Another engine can implement the same interface. This design adds no generic policy-engine layer.

---

## Solution Investigations

### How other catalogs do it

| | Apache Polaris | Unity Catalog 0.8.0 |
|---|---|---|
| Question | Operation plus target and secondary resources | Privilege plus resource and parents |
| Calls | One per authorization intent | One per privilege |
| Native grants | Ignored for decisions | Kept for management, ignored for decisions |
| OPA returns an error status | Denies | Reports the service as unavailable |

This proposal follows Unity Catalog on privileges, native grants and errors. It adds batching because Gravitino filters lists object by object. The Trino OPA plugin sets a precedent: its batch endpoint receives many resources and returns the indices the user may access.

### Options considered

| Approach | Pros | Cons | Decision |
|---|---|---|---|
| A. Call OPA from `authorize()` and `deny()` | No changes to shared code | Has all three problems above | Rejected: the parent-scope bypass is a security defect |
| B. Send operations such as `LOAD_TABLE` | Natural for policy authors | Every endpoint, handler and list filter needs a stable operation name; replaces the expressions as the source of truth | Rejected: much larger change, and rules could drift from the built-in authorizer |
| C. Copy OPA results into jCasbin | Fast local checks | OPA answers questions and does not list grants; revocations would lag | Rejected: cannot represent conditional policies |
| D. As E, but keep ownership decisions in Gravitino | Works before a policy has an `OWNER` rule | Owners bypass central policy, and OPA cannot control owner-only operations such as dropping a table | Rejected: central policy would not cover the most powerful access |
| E. Ask about the target privilege and ownership, in batches | Keeps current expressions; safe for name-based rules; few calls | Two small additions to `GravitinoAuthorizer` | **Chosen** |

---

## Proposal

### Overview

```text
REST / Iceberg REST / Lance REST
        |
        v
Authorization expression (unchanged)
        |  1. collect the checks in the expression
        v
OpaAuthorizer.prefetch ---- 2. one POST per batch ----> OPA
        |                 <--- allowed indices --------
        |  3. store decisions in AuthorizationRequestContext
        v
Expression evaluates from stored decisions --> allow / 403 / 503
```

`OpaAuthorizer` lives in `server-common` and is loaded through the existing `gravitino.authorization.impl` setting. It uses the JDK HTTP client, so it adds no dependency. It is not placed under `authorizations/`, because those modules push permissions to external systems.

`OpaAuthorizer` holds a `JcasbinAuthorizer` for facts that Gravitino owns: owners, roles and metalake membership. It never uses that instance's grant decisions.

### Who decides what

| Check | Decided by | Notes |
|---|---|---|
| Privileges | OPA | |
| Ownership (`isOwner`) | OPA, as action `OWNER` | The input says whether the caller owns the object in Gravitino |
| Set owner; grant or revoke privileges | OPA | Uses `OWNER` and `MANAGE_GRANTS`. See [Grant and owner management](#grant-and-owner-management) |
| Service administrator | Gravitino | Needed to create the first metalake |
| Metalake membership, `SELF`, active-role validation | Gravitino | Identity facts, not policy |
| Tag-based grants | Not supported | Startup fails if `tagBasedAuthorization.enabled` is also `true`, so tag policies are never silently ignored |
| Domain and definition privileges | Refused at every scope in phase 1 | Domains, glossary terms and knowledge base articles. See [Phase 1 limits](#phase-1-limits) |

**Ownership.** OPA decides ownership because many operations, including dropping a table, depend only on it. Gravitino still records owners and reports them as `resource.owned`, but that is an input to the policy and grants nothing by itself. Policy authors need to know three things:

- **`OWNER` on a parent covers its children.** Allowing it on a catalog gives full access to everything in that catalog, as ownership does today. Refusing `OWNER` on one table does not restrict someone who is allowed `OWNER` on its catalog.
- **Broad rules must exclude `OWNER`.** A rule that allows every action would also allow `OWNER` on the metalake.
- **A policy with no `OWNER` rule recognizes no owners.** Even a metalake's creator could not manage it. The shipped example keeps current owner behavior with one rule.

Role and grant APIs keep working and storing data, but grants do not affect decisions while OPA is active. The server logs a warning at startup.

### Interface changes

Two default methods are added to `GravitinoAuthorizer`:

```java
/**
 * Decides a privilege on the last non-null scope. Empty means the caller must
 * evaluate allow and deny at every scope, as it does today.
 */
default Optional<Boolean> authorizeEffective(
    Principal principal,
    String metalake,
    List<MetadataObject> scopes,
    Privilege.Name privilege,
    AuthorizationRequestContext requestContext) {
  return Optional.empty();
}

/** Resolves checks together before evaluation. The default does nothing. */
default void prefetch(
    Principal principal,
    String metalake,
    Collection<AuthorizationCheck> checks,
    AuthorizationRequestContext requestContext) {}
```

`AuthorizationCheck` is an immutable record containing the scopes and either a privilege or `OWNER`.

Existing custom authorizers compile and behave as before. The built-in authorizer overrides neither method.

**Expression changes.** `TagAuthorizationAdapter` already evaluates some `ANY_*` privileges from a list of scopes ending in the target. All `ANY_*` privileges will use that path, and the adapter will call `authorizeEffective` first. The converter will also return the checks found in each expression, cached with the converted expression.

**Which object is asked about:**

| Privilege | Resource in the question |
|---|---|
| Most privileges | The deepest object present, such as the table for `SELECT_TABLE` |
| `USE_CATALOG`, `USE_SCHEMA` | The catalog; the schema |
| `CREATE_TABLE` | The schema when creating a table. When an Iceberg REST load or existence check also accepts `CREATE_TABLE`, the named table |
| `CREATE_SCHEMA` | The catalog, or the parent schema for a nested schema. An existence probe asks about the probed schema |
| Metalake privileges, such as `CREATE_CATALOG` | The metalake |

The `CREATE_TABLE` case matters. Iceberg REST accepts `CREATE_TABLE` as one way to load a table. Asking about the schema there would let anyone who can create tables load restricted ones.

**`deny()`** returns `false`. OPA returns one final decision, so there is no separate deny. One current rule relies on deny alone: built-in job templates are visible to metalake users unless `USE_JOB_TEMPLATE` is denied. OPA cannot hide those templates in phase 1. Running them still needs an allowed `RUN_JOB`.

**List shortcut.** The parent-privilege shortcut is skipped, because access to a parent does not prove access to each child. The owner shortcut remains: `OWNER` on a parent already grants access to its children in the current expressions.

### Grant and owner management

`CAN_OPERATE_METADATA_PRIVILEGE` and `CAN_SET_OWNER` do not expand to `ANY_*` checks. They call `hasMetadataPrivilegePermission()` and `hasSetOwnerPermission()`, and the built-in versions walk the parents themselves. `OpaAuthorizer` implements both methods and does not delegate them to its `JcasbinAuthorizer`.

| Method | Allowed when |
|---|---|
| `hasSetOwnerPermission` | `OWNER` is allowed on the metalake; or `OWNER` is allowed on the target or one of its parents, and parent usage is allowed for that object |
| `hasMetadataPrivilegePermission` | `MANAGE_GRANTS` is allowed on the target and parent usage is allowed for the target; or `hasSetOwnerPermission` allows it |

- **`MANAGE_GRANTS` is asked only about the target.** Allowing it on a catalog does not allow grant changes on a table in that catalog. `OWNER` on a parent still does, as described above.
- **Parent usage** means `USE_CATALOG` on the catalog for a schema, and both `USE_CATALOG` on the catalog and `USE_SCHEMA` on the schema for objects inside a schema. Each is asked about that catalog or schema only. The built-in authorizer accepts `USE_SCHEMA` unless `USE_CATALOG` is denied. OPA has no separate deny, so `USE_CATALOG` must be allowed.
- **Each method prefetches its own checks**, because the expression converter cannot see inside the method. A grant on a table needs one OPA request with 7 checks: `OWNER` on the metalake, catalog, schema and table, plus `MANAGE_GRANTS`, `USE_CATALOG` and `USE_SCHEMA`.

**Requests that change grants on several objects.** Overriding a role's privileges needs only `MANAGE_GRANTS` on the metalake, and creating a role needs only `CREATE_ROLE`. Both accept grants on any object, so they would bypass a refusal on a child. The single and bulk endpoints will call `authorizeEffective` with `MANAGE_GRANTS` for each object. If it returns a decision, they also require `hasMetadataPrivilegePermission` for that object. If it returns empty, as the built-in authorizer does, behavior is unchanged. An override checks the objects in the request and those already in the role, because it also removes grants. One refused object rejects that role's whole change.

These grants do not affect OPA decisions, but they are stored, can be pushed to external systems, and take effect if the server returns to the built-in authorizer.

### OPA contract

Gravitino sends `POST {decisionUrl}`:

```json
{
  "input": {
    "version": 1,
    "principal": {
      "name": "alice",
      "groups": ["analysts"],
      "roles": ["sales_reader"],
      "attributes": {"region": "emea"}
    },
    "context": {"metalake": "prod"},
    "checks": [
      {
        "action": "OWNER",
        "resource": {
          "type": "TABLE",
          "name": "orders",
          "full_name": "lake.sales.orders",
          "owned": false,
          "parents": [
            {"type": "SCHEMA", "name": "sales"},
            {"type": "CATALOG", "name": "lake"},
            {"type": "METALAKE", "name": "prod"}
          ]
        }
      },
      {
        "action": "SELECT_TABLE",
        "resource": {"type": "TABLE", "name": "orders", "...": "as above"}
      }
    ]
  }
}
```

| Field | Meaning |
|---|---|
| `version` | Contract version. Fields may be added within a version; removals or changed meanings need a new one |
| `principal.groups` | Groups from the authenticated principal |
| `principal.roles` | Gravitino roles held directly or through groups, limited to the active roles for this request |
| `principal.attributes` | Only the trusted user attributes named in configuration |
| `action` | A `Privilege.Name` value, or `OWNER` |
| `resource.parents` | Ancestors, nearest first, including ancestor schemas of a nested schema |
| `resource.owned` | Whether the caller, or one of their groups, owns this object in Gravitino |

Access tokens, table properties, storage locations and credentials are never sent.

The response lists the positions of the allowed checks:

```json
{"result": {"allowed": [1]}}
```

| Response | Result |
|---|---|
| Valid `allowed` array | Listed checks are allowed; all others are denied |
| Empty array | Everything is denied |
| No `result`, wrong type, or an index out of range | `503` |
| Status other than `200`, timeout or connection failure | `503` |

OPA returns `200` without `result` when the decision path does not exist. Treating that as an error exposes a wrong URL or a missing Gravitino adapter. If the adapter is loaded without an organization policy, OPA returns an empty array and everything is denied.

Gravitino ships an adapter so that policy authors write rules for one check:

```rego
package gravitino.authz

import rego.v1

decision := {"allowed": [i |
	some i, check in input.checks
	data.gravitino.policy.allow with input as {
		"principal": input.principal,
		"context": input.context,
		"action": check.action,
		"resource": check.resource,
	}
]}
```

Example policy, tested together with the adapter on OPA 1.23.3:

```rego
package gravitino.policy

import rego.v1

default allow := false

# Keep Gravitino's ownership behavior.
allow if {
	input.action == "OWNER"
	input.resource.owned
}

allow if {
	input.action in {"USE_CATALOG", "USE_SCHEMA"}
	"analysts" in input.principal.groups
}

allow if {
	input.action == "SELECT_TABLE"
	"analysts" in input.principal.groups
	some parent in input.resource.parents
	parent.type == "SCHEMA"
	parent.name == "sales"
	not startswith(input.resource.name, "restricted_")
}
```

**Active roles.** Narrowing active roles changes only `principal.roles`. A policy that allows a user or group directly is unaffected by it, and the user documentation must say so.

### Configuration

| Setting | Default | Description |
|---|---|---|
| `gravitino.authorization.impl` | jCasbin class | Set to `org.apache.gravitino.server.authorization.opa.OpaAuthorizer` |
| `gravitino.authorization.opa.decisionUrl` | (required) | For example, `https://opa:8181/v1/data/gravitino/authz/decision` |
| `gravitino.authorization.opa.timeoutMs` | `2000` | Limit for one OPA request |
| `gravitino.authorization.opa.maxBatchSize` | `500` | Maximum checks in one OPA request |
| `gravitino.authorization.opa.bearerTokenFile` | (none) | File holding the token; reread when it changes |
| `gravitino.authorization.opa.userAttributes` | (none) | Trusted user attributes to include |

TLS uses the JVM trust store. HTTP redirects are not followed. A plain `http` URL to a host other than loopback logs a warning, because responses decide access.

### User process

1. The administrator loads the Gravitino adapter and an organization policy into OPA.
2. They set `gravitino.authorization.enable`, `serviceAdmins`, `impl` and `opa.decisionUrl`, then restart the server.
3. A service administrator creates a metalake and adds users, as today.
4. A user loads or lists metadata. OPA decides what they can access.
5. To change access, the administrator updates the OPA policy. New requests use it without a Gravitino restart.

### Implementation process

**Point requests.** The interceptor validates the user, then calls `prefetch` with the checks in the endpoint's expression. Loading a table through the Gravitino REST API produces 8 checks in one OPA request: `OWNER` on the metalake, catalog, schema and table, plus `USE_CATALOG`, `USE_SCHEMA`, `SELECT_TABLE` and `MODIFY_TABLE`. The expression then reads the stored decisions.

**List requests.** `MetadataAuthzHelper` calls `prefetch` for the whole list before its per-object loop. Listing 1,000 tables produces 3,003 checks: three shared parent ownership checks, plus ownership, `SELECT_TABLE` and `MODIFY_TABLE` for each table. At 500 per batch, that is 7 requests. Owner lookups for `resource.owned` keep using the existing thread pool and owner cache.

**Checks not collected in advance.** Custom handlers may call the authorizer directly. A missing decision is requested individually and stored for the rest of the request.

**Failures.** `OpaAuthorizer` throws Gravitino's existing `ServiceUnavailableException`. It must reach the client as `503` whether it occurs before the endpoint runs or while the endpoint filters its results.

*Shared code:*

1. `AuthorizationExpressionEvaluator` unwraps it from the OGNL exception and the `RuntimeException` around it.
2. `MetadataAuthzHelper.doFilter` calls `prefetch` on the request thread, so most outages are thrown there directly. A check that was not prefetched can still fail in a worker thread. The worker rethrows `ServiceUnavailableException` instead of dropping the object, and `doFilter` unwraps the `CompletionException` from `join()`. Callers never see a `CompletionException`. Other exceptions keep their current behavior.

*Each server, because each maps exceptions differently:*

| Server | Before the endpoint runs | Inside the endpoint, such as list filtering |
|---|---|---|
| Gravitino REST | `GravitinoInterceptionService` returns `500` for unknown exceptions. Add a `503` case | `BaseExceptionHandler` already returns `503`. `OntologyRestSupport.run` returns `500` and needs a `503` case. Bulk role creation and removal record failures per item in a `200` response and must rethrow this one |
| Iceberg REST | `isExceptionPropagate` accepts only Iceberg exceptions, so others are wrapped and become `500`. Accept Gravitino's `ServiceUnavailableException` | `IcebergExceptionMapper` maps only Iceberg's `ServiceUnavailableException`. Convert Gravitino's to it in `toClientFacingException`, which `toRESTResponse` always calls |
| Lance REST | `isExceptionPropagate` accepts only Lance exceptions. Accept Gravitino's `ServiceUnavailableException` | `LanceExceptionMapper` returns an internal error for unknown exceptions. Convert Gravitino's exception to Lance's `ServiceUnavailableException` |

The response says that authorization is unavailable. It does not include the OPA URL or response body, which are only logged.

There are no automatic retries. A client can retry the `503`.

**Caching.** Decisions are reused only within one request. There is no shared cache in phase 1, so policy changes apply to the next request. Running OPA beside each Gravitino server keeps latency low.

**Observability.** The server records OPA request latency, batch size and failures by type. Existing denial events still apply. Bearer tokens are never logged.

### Phase 1 limits

Domains, glossary terms and knowledge base articles do not use the shared expressions. `DomainAccess`, `GlossaryAccess`, `GlossaryBindingAccess` and `ArticleAssetAccess` check each scope themselves, so they have the parent-scope problem. Some also run inside a database transaction, where an HTTP call would hold a connection.

In phase 1, `OpaAuthorizer` refuses these five privileges **by action, at every scope**, without asking OPA:

- `USE_DOMAIN` and `MANAGE_DOMAIN`
- `VIEW_DEFINITION`, `CREATE_DEFINITION` and `MANAGE_DEFINITIONS`

The rule cannot depend on the resource type. `DomainAccess.allowed()` and `GlossaryAccess.effective()` also check these privileges on the metalake, so refusing them only on domains, terms and articles would let an allow on the metalake grant access to all of them. The refusal is applied in `authorize`, `authorizeEffective` and `prefetch`, before a request is built. A policy that allows one of these actions therefore has no effect in phase 1.

The effects are:

| Caller | Domains | Glossary terms and articles |
|---|---|---|
| OPA allows `OWNER` on the metalake | Full access | Full access, except asset bindings |
| OPA allows `OWNER` on a domain or its parent domain | Can read and manage that domain | No access |
| Anyone else, including owners of a term or article | Only the built-in General domain, read-only | No access |

- These ownership checks can still call OPA inside a transaction.
- Binding glossary terms or articles to assets fails for everyone. It requires `supportsResolvedTargetAuthorization()`, which this name-based authorizer does not support.
- The built-in General domain stays visible to all metalake users, because only a deny can hide it.
- `MANAGE_GRANTS` on a domain is not one of the five. OPA decides it for that domain only.

Phase 2 moves these helpers to `authorizeEffective` and resolves decisions before a transaction starts.

The standalone Iceberg REST server has no access control today, and this design does not add it.

### Backward compatibility

- The default authorizer, REST APIs, clients and stored metadata do not change.
- Switching to OPA is a server configuration change. Stored roles and grants are kept, so switching back restores the previous behavior.
- All servers in a cluster should use the same authorizer. During a rolling change, different servers can reach different decisions.
- The built-in authorizer does not throw `ServiceUnavailableException`, so its decisions are unaffected. The mapper changes are visible elsewhere: if another component throws Gravitino's `ServiceUnavailableException`, Iceberg REST, Lance REST and the ontology APIs will return `503` instead of `500`.

### Testing

| Area | What must be proven |
|---|---|
| Bypass | The `restricted_` policy above hides and refuses the restricted table on load and list, including Iceberg REST loads by a user with `CREATE_TABLE` on the schema |
| Built-in authorizer | Expression decisions are identical before and after the converter change, including denies and tag grants |
| Batching | One request for a table load; at most 7 for 1,000 tables |
| Grant bypass | OPA allows `MANAGE_GRANTS` on the metalake, catalog and schema but refuses it on a table. Grant, revoke, bulk grant, role override and role creation for that table are refused and store nothing. They return `403`, except bulk role creation, which reports the refused role as a per-item error. Refusing `USE_CATALOG` or `USE_SCHEMA` also refuses the change. `OWNER` on the catalog still allows it |
| Phase 1 refusals | OPA allows all five domain and definition privileges on the metalake for a caller it refuses `OWNER`. The caller cannot create, read or manage domains, terms or articles, except to read the General domain, and OPA receives none of the five actions |
| Failure | Timeout, `500`, missing `result` and invalid indices give `503` on point and list requests in all three servers |
| Outage during filtering | OPA answers the endpoint check, then fails. Listing tables returns `503` in each server's error format, never `200` or `500`. This is tested with the failure in `prefetch` and in a worker thread. Ontology APIs and bulk role creation and removal are also covered |
| Ownership | A policy can preserve, restrict or replace Gravitino ownership. With no `OWNER` rule, a recorded owner cannot drop a table |
| Active roles | `principal.roles` contains only held, active roles |
| Data exposure | Tokens, properties and locations are absent from the OPA input |
| End to end | A Docker test uses a real OPA server and the shipped Rego files |

### Open questions

1. Is it acceptable that domains, glossary terms and articles are [mostly limited to metalake owners](#phase-1-limits) in phase 1?
2. Should role and grant changes be rejected while OPA is active, instead of being stored with a warning?

---

## Task Breakdown

### Phase 1: OPA for expression-based checks

- [ ] Add `authorizeEffective`, `prefetch` and `AuthorizationCheck` in `core/`
- [ ] Route all `ANY_*` privileges through `TagAuthorizationAdapter`, with decision-equivalence tests
- [ ] Return the checks contained in each expression from `AuthorizationExpressionConverter`
- [ ] Call `prefetch` for point requests and list filtering
- [ ] Preserve `ServiceUnavailableException` through evaluation and list filtering, including `CompletionException` unwrapping (parallel)
- [ ] Return `503` from the interceptors and exception mappers of all three servers, `OntologyRestSupport` and bulk role creation and removal (parallel)
- [ ] Expose a caller's effective role names from `JcasbinAuthorizer` (parallel)
- [ ] Implement the OPA HTTP client, configuration and response validation
- [ ] Implement `OpaAuthorizer` and its startup checks, including the five phase 1 refusals
- [ ] Implement target-only `hasMetadataPrivilegePermission` and `hasSetOwnerPermission`
- [ ] Check every affected object when a role is created or its privileges are overridden
- [ ] Ship the Rego adapter and example policy, with `opa test` coverage
- [ ] Add Docker integration tests with a real OPA server
- [ ] Add OPA setup, input contract and limits to `docs/security/`

### Phase 2: Remaining objects

- [ ] Move `DomainAccess` to `authorizeEffective`
- [ ] Move `GlossaryAccess` and `GlossaryBindingAccess` to `authorizeEffective`, resolving decisions outside database transactions
- [ ] Move `ArticleAccess` and `ArticleAssetAccess` in the same way
- [ ] Support asset bindings by resolved target ID
- [ ] Let policies control visibility of built-in job templates and the General domain

### Phase 3: Only if users need it

- [ ] Include effective tags in the OPA input
- [ ] Add a short-lived shared decision cache, with a documented revocation delay
