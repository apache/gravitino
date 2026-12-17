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

Extend `restricted-sql-v1` with two functions that read verified facts from the current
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

| Department | Verified client | Result for the mask above |
| --- | --- | --- |
| `HR` | `hr-portal` | Original value |
| `HR` | `analytics` | Fixed mask |
| `Sales` | `hr-portal` | Fixed mask |
| `HR` | Missing | Table load fails |

The server chooses a projection before the reader scans any rows. The mask still takes
one column and cannot choose a projection based on a second column.

## Which attributes can a policy use?

Administrators map attribute keys to trusted, top-level JWT claims. The mappings are the
allowlist. Both lists default to empty. The following properties are proposed additions
to the [OAuth configuration](../docs/security/how-to-authenticate.md#oauth-mode).

```properties
gravitino.authenticator.oauth.userAttributes=country=country_code,department=department
gravitino.authenticator.oauth.requestAttributes=client_id=client_id
```

Each comma-separated entry maps one case-sensitive attribute key to one exact claim name.
Split each entry at the first `=`. Reject blank names, duplicate keys within a list,
and malformed entries at startup. The two lists are independent. A user attribute can
never satisfy a request attribute lookup. This first version supports only `client_id`
in the request list.

Keep the mapping definition in core so both the policy manager and server authenticators
can consume it without a dependency from core on server code. At startup,
`GravitinoEnv` passes the allowed keys to `PolicyManager`. Only the authenticator needs
to know the corresponding claim names. For example, a policy refers to `country`, and
the validator reads `country_code` from the verified token.

- **User attributes** describe the effective subject. Map only claims that the identity
  provider controls. A signed, user-editable profile field is unsuitable for access decisions.
- **Request attributes** describe the authenticated call. Map `client_id` only when the
  issuer vouches for the OAuth client that obtained the access token. The token audience
  identifies the receiving service. It cannot establish the calling application.

If a shared engine uses its own token for every query, Gravitino sees that engine's
identity. It cannot infer the original application from a forwarded header. Deployments
that need that distinction must preserve it in a verified credential. A bearer token
alone also cannot prove which process presented it.

## Validation and failure behavior

Both functions accept one nonblank string literal and return a non-null `STRING`.
Function names follow the existing case-insensitive rules. Values use exact, case-sensitive
string comparisons. There is no implicit conversion of numbers, lists, objects or booleans.

1. **Policy write.** The existing grammar accepts function calls. Add the two names to
   `SqlFunction` and check their argument and result types in `SqlTypeValidator`. On create
   or content replacement, `PolicyManager` checks every referenced name against its
   configured list, including calls in unselected branches. Reject unknown names before
   saving. Keep parsing independent of any user's claims. Renames and comment edits
   retain their existing behavior.
2. **Authentication.** The built-in static-key and JWKS validators extract mapped values
   only after verifying the access token's signature, expected issuer, service audience
   and validity period. When mappings are configured, require an explicit expected issuer
   through `gravitino.authenticator.oauth.authority` and enforce it in both validators.
   The static-key path needs an issuer check. Preserve current authentication behavior
   when the lists are empty. Never decode the forwarded authorization header a second time.
3. **Binding.** Resolve a call from an immutable snapshot for this request. Missing,
   unmapped, blank, malformed or non-string values are unavailable. Apply the existing
   4 KiB UTF-8 string literal limit to attribute values. A lookup of an unavailable value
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
  -> UserPrincipal with an immutable snapshot of mapped attributes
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
resolved value as a typed constant, just as for `CURRENT_USER()`. Never interpolate a
claim into SQL source. Reuse the snapshot across all filters, masks and conflict checks
for the load. No remote identity lookup is needed during conversion.

**Limit disclosure.** The policy stores only the expression. Neither the token nor the
attribute maps belong in errors, logs, audit events or the response. A resolved filter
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
- **Conversion.** Exercise the mask table above, missing and oversized values, unselected
  `CASE` arms, removed mappings and a claim containing a single quote. Verify that no
  sensitive values enter diagnostics and that existing username and group policies still work.
- **Iceberg REST and Spark.** Load the same tagged table concurrently as the same user
  with different countries and clients. Check the actual rows and masked values. Repeat
  with the other request's ETag, then omit a required claim and verify that the load fails.
  Confirm that table authorization still denies an unauthorized caller.
