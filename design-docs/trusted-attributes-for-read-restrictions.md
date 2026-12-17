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

# Trusted user and request attributes for read restrictions

Proposal for [#15812](https://github.com/apache/gravitino/issues/15812).

A sales analyst should see orders from their assigned country. An HR employee should see
unmasked values only through the approved HR application. Today a policy can check the
[effective username and group membership](../docs/policies.md#function-contract). Encoding
every country as a group still cannot distinguish two applications acting for the same user.

Extend `restricted-sql-v1` with functions that read verified facts from the current
request. The first consumer is the experimental Iceberg REST service. Table authorization,
tag selection, and conflict resolution stay unchanged. These functions cannot grant access,
change active roles, or choose which policies apply.

## Policy examples

A `system_row_filter` can compare a column with the user's country.

```sql
(country STRING) RETURNS BOOLEAN ->
  country = user_attribute('country')
```

For a user assigned to Canada, the reader receives a predicate equivalent to
`country = 'CA'`. Rows with a null country do not pass the filter.

A `system_column_mask` can decide whether to reveal a value using both the user's
department and the OAuth client identified by the token issuer.

```sql
(value STRING) RETURNS STRING ->
  CASE
    WHEN user_attribute('department') = 'HR'
      AND request_attribute('client_id') = 'hr-portal'
    THEN value
    ELSE mask_to_fixed_value(value)
  END
```

Suppose the HR portal and a SQL editor have separate OAuth client registrations.
The first two rows show the same employee using both tools. Gravitino expects
`GravitinoServer` as its service audience.

| Department | Verified client | Token audience | Result for the mask above |
| --- | --- | --- | --- |
| `HR` | `hr-portal` | `GravitinoServer` | Original value |
| `HR` | `sql-editor` | `GravitinoServer` | Fixed mask |
| `Sales` | `hr-portal` | `GravitinoServer` | Fixed mask |
| `HR` | Missing | `GravitinoServer` | Table load fails |
| `HR` | `hr-portal` | `other-api` only | Authentication fails before policy evaluation |

The server chooses a projection before the reader scans any rows. The mask still takes
one column and cannot choose a projection based on a second column.

## Which attributes can a policy use?

Administrators map attribute keys to trusted, top-level JWT claims and choose which
audience values policies may test. All three allowlists default to empty. These are
proposed additions to the [OAuth configuration](../docs/security/how-to-authenticate.md#oauth-mode).

```properties
gravitino.authenticator.oauth.userAttributes=country=country_code,department=department
gravitino.authenticator.oauth.requestAttributes=client_id=client_id
gravitino.authenticator.oauth.policyAudiences=urn:example:exports
```

Each entry in the first two comma-separated lists maps a case-sensitive attribute key
to an exact claim name. Split each entry at the first `=`. Reject blank names, duplicate
keys within a list and malformed entries at startup. A user attribute cannot satisfy a
request attribute lookup. The request list initially supports only `client_id`. Reserve
`aud` for audience checks and reject attempts to map it to a scalar attribute.

`policyAudiences` lists exact, case-sensitive audience values separated by commas.
Reject blank or duplicate entries. This list controls which values a policy may query.
It cannot change which tokens Gravitino accepts as intended for this service.

Keep the mapping definition in core so both the policy manager and server authenticators
can consume it without a dependency from core on server code. At startup,
`GravitinoEnv` passes allowed keys and audiences to `PolicyManager`. The authenticator
uses the claim names. For example, a policy refers to `country`, and the validator
reads `country_code` from the verified token.

- **User attributes** describe the effective subject. Map only claims that the identity
  provider controls. A signed, user-editable profile field is unsuitable for access decisions.
- **Request attributes** describe the authenticated call. Use the issuer's verified
  [access-token client ID](https://www.rfc-editor.org/rfc/rfc9068.html#section-2.2).
  If the issuer documents `azp` as the client ID for its access tokens, configure
  `client_id=azp` explicitly. Never fall back to another claim, a tool name supplied
  by the caller, `User-Agent`, or Gravitino's own configured web client ID.

A shared query engine or MCP gateway using one service credential identifies only that
client. To distinguish tools behind it, use separate client registrations and preserve
the verified client identity on the hop to Gravitino. A client ID alone cannot identify
an individual tool invocation or prove which process presented a bearer token.

### Checking the token audience

The [JWT audience](https://www.rfc-editor.org/rfc/rfc7519.html#section-4.1.3) identifies
intended recipients. Both [static-key](../server-common/src/main/java/org/apache/gravitino/server/authentication/StaticSignKeyValidator.java)
and [JWKS](../server-common/src/main/java/org/apache/gravitino/server/authentication/JwksTokenValidator.java)
validation must still require the configured `gravitino.authenticator.oauth.serviceAudience`.
Testing only that value in a policy would be true for every authenticated OAuth request.

Use `has_audience('urn:example:exports')` to test whether a token also targets the export
API. For example, to keep values masked on such tokens, add
`AND NOT has_audience('urn:example:exports')` to the HR condition above. A token issued
only for Gravitino passes this extra condition. A token issued for both services fails
it. The client ID check still applies in either case.

When `policyAudiences` is configured, accept a nonblank `aud` string or a nonempty array
of nonblank strings. Reject a missing or malformed audience during authentication, even
if a mixed-type array includes the service audience. Normalize the verified recipients
to a set and retain only the intersection with `policyAudiences` for policy evaluation.

A verified set with no match yields `FALSE` for an allowed lookup. An unavailable
snapshot or a lookup removed from the allowlist fails the load, even under `NOT`.

## Validation and failure behavior

Each function takes one nonblank string literal. `user_attribute` and `request_attribute`
return a non-null `STRING`. `has_audience` returns a non-null `BOOLEAN`.
Function names follow the existing case-insensitive rules. Values use exact, case-sensitive
string comparisons. There is no implicit conversion of numbers, lists, objects or booleans.

1. **Policy write.** The existing grammar accepts function calls. Add the three names to
   `SqlFunction` and check their argument and result types in `SqlTypeValidator`. On create
   or content replacement, `PolicyManager` checks every attribute key and audience against its
   configured list, including calls in unselected branches. Reject unknown names before
   saving. Keep parsing independent of any user's claims. Renames and comment edits
   retain their existing behavior.
2. **Authentication.** The built-in static-key and JWKS validators extract mapped values
   only after verifying the access token's signature, expected issuer, service audience
   and validity period. If any list is enabled, require an explicit expected issuer
   through `gravitino.authenticator.oauth.authority` and enforce it in both validators.
   The static-key path needs an issuer check. Preserve current authentication behavior
   when the lists are empty. Never decode the forwarded authorization header a second time.
3. **Binding.** Resolve a call from an immutable snapshot for this request. Missing,
   blank, malformed or non-string scalar attributes and removed keys are unavailable.
   Apply the 4 KiB UTF-8 literal limit to values. A lookup of an unavailable value
   fails the table load through the existing restriction error path. Never substitute
   SQL `NULL`, an empty string or a default value. For example, a missing department
   must not select the `ELSE` arm of a mask that reveals the original value.
4. **Evaluation.** Preserve the existing [CASE evaluation rules](../docs/policies.md#case-and-sql-null-semantics).
   A value used only in an unselected result arm is never fetched. All evaluated calls
   must succeed. A request lacking an attribute can still read an unrelated table.
   An invalid token continues to fail authentication independently of policy evaluation.

## From token validation to the reader

```text
Verified OAuth claims
  -> UserPrincipal with an immutable snapshot of mapped attributes and allowed audiences
  -> existing table authorization and effective tag resolution
  -> IdentityBindingContext for this load
  -> typed constants in the row filter or mask condition
  -> existing Iceberg predicate and projections
```

**Preserve the authenticated identity.** Populate the snapshot even when the token has
no groups. Keep existing [UserPrincipal](../core/src/main/java/org/apache/gravitino/UserPrincipal.java)
constructors usable with an empty snapshot. Preserve it when
[OAuth2TokenAuthenticator](../server-common/src/main/java/org/apache/gravitino/server/authentication/OAuth2TokenAuthenticator.java)
attaches the forwarding token and when `withActiveRoles` copies the principal. Discard it
when changing the effective subject. Never transfer an actor's attributes to another user.
Authenticators that do not provide verified attributes supply no values.

**Bind once per load.** Extend the [experimental loader](../iceberg/iceberg-rest-server-experiment/src/main/java/org/apache/gravitino/iceberg/service/restriction/ExperimentalIcebergReadRestrictionLoader.java)
to capture attributes alongside groups from the same principal. Require the principal
to match the effective user. Add lookups to `IcebergReadRestrictionConverter.BindingContext`
with defaults that report unavailable values. In `SqlRestrictionBinding`, bind each
attribute as a string constant like `CURRENT_USER()` and each audience test as a Boolean
like `is_group_member()`. Never interpolate a claim into SQL source. Reuse the snapshot
across filters, masks and conflict checks. Conversion needs no remote identity lookup.

**Limit disclosure.** The policy stores only the expression. Keep the token, attribute
maps and audience set out of errors, logs, audit events and responses. A resolved filter
can still contain a literal such as `'CA'` that the reader must see. Only allow claims
suitable for disclosure to that reader. A mask condition evaluated entirely on the server
sends only the resulting projection, which may itself reveal the outcome of the condition.

**Revalidate conditional reads.** Never cache bound restrictions by username or principal
equality. Two concurrent requests for one user may carry different clients or claims.
Keep the [load-table ordering](../iceberg/iceberg-rest-server/src/main/java/org/apache/gravitino/iceberg/service/rest/IcebergTableOperations.java)
that resolves restrictions before checking `If-None-Match`. Use the canonical restriction
result in the ETag. A different projection or predicate must invalidate the prior result
even when the metadata location is unchanged. A failed binding must never return a 304.
Readers must isolate their table caches by authenticated session and reload when credentials
change. Claim updates take effect with a new validated token and a fresh load.

## Compatibility and rollout

The proposed change extends the [initial read-restriction design](tag-based-read-restrictions-for-iceberg-rest.md#non-goals).
It requires no new policy type, metadata migration, REST field or Iceberg expression.
Existing policies continue to work without attribute mappings. The stable Iceberg runtime
does not gain restriction enforcement through this proposal.

Upgrade all policy writers and enforcing servers before deploying identical mappings and
enabling attribute-dependent policies. Older parsers reject the new functions. To roll back,
replace dependent expressions with equivalent or more restrictive rules before removing
mappings. A removed mapping makes the corresponding lookup unavailable. Operators must
review a mapping change as a policy change because it can alter results without editing SQL.

## Verification plan

- **Parser and policy writes.** Test both examples, wrong arity, dynamic keys, case
  differences, unknown aliases and changes to unrelated policy metadata.
- **Authentication.** Exercise both JWT validators with and without groups, wrong issuer
  or audience, expired tokens, invalid signatures, forged headers and non-string claims.
  Verify that forwarding and active-role selection preserve the snapshot.
- **Tool and audience checks.** Use the same subject and audience with two client IDs.
  Repeat with an explicitly mapped `azp`. Test scalar and array audiences, reordered
  arrays, a mixed-type array, case differences, a missing client ID, and an unavailable
  audience snapshot under `NOT`. An extra allowed audience alone must never authenticate.
- **Conversion.** Exercise the mask table above, missing and oversized values, unselected
  `CASE` arms, removed mappings and a claim containing a single quote. Verify that no
  sensitive values enter diagnostics and that existing username and group policies still work.
- **Iceberg REST and Spark.** Load the same tagged table concurrently as the same user
  with different countries, clients and audiences. Check the rows and masked values. Repeat
  with the other request's ETag, then omit a required claim and verify that the load fails.
  Confirm that table authorization still denies an unauthorized caller.
