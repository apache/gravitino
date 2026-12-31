---
title: "Manage Policies"
slug: "/manage-policies-in-gravitino"
keyword: "policy management, policy, policies, Gravitino, data governance"
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

This page covers the Gravitino API for policies and policy-to-tag associations. For the policy
model and how object policy lookup works, see
[Policies](./policies.md). To move from direct object policy associations, follow
[Migration Guide](./migration-guide.md).

The examples below cover REST, Java, and the Python client.

## Policy Operations

### Create a Policy

A policy needs a name and a type. Content carries the rules, the object types the policy supports,
and optional properties. For a built-in policy, `supportedObjectTypes` cannot be changed after
creation. Updating custom policy content replaces the whole content and can change this field.
Object policy lookup does not filter by this field; consumers decide which policy types they can
use.

`policyType` accepts the known wire values case-insensitively (for example `CUSTOM` and
`System_Iceberg_Compaction`). Gravitino stores and returns the canonical lowercase value listed in
the OpenAPI schema. Unknown types such as `system_iceberg_bogus` return HTTP 400 that names the
type.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "name": "retention_30d",
  "comment": "Thirty day retention",
  "policyType": "custom",
  "enabled": true,
  "content": {
    "customRules": {"retentionDays": 30},
    "supportedObjectTypes": ["CATALOG", "SCHEMA", "TABLE"],
    "properties": {"owner": "platform"}
  }
}' http://localhost:8090/api/metalakes/test/policies
```

</TabItem>
<TabItem value="java" label="Java">

```java
PolicyContent content = PolicyContents.custom(
    ImmutableMap.of("retentionDays", 30),
    ImmutableSet.of(
        MetadataObject.Type.CATALOG,
        MetadataObject.Type.SCHEMA,
        MetadataObject.Type.TABLE),
    ImmutableMap.of("owner", "platform"));

Policy policy = client.createPolicy(
    "retention_30d", "custom", "Thirty day retention", true, content);
```

</TabItem>
<TabItem value="python" label="Python">

```python
from gravitino.api.policy.policy_contents import PolicyContents
from gravitino.api.metadata_object import MetadataObject

content = PolicyContents.CustomContent(
    {"retentionDays": 30},
    {
        MetadataObject.Type.CATALOG,
        MetadataObject.Type.SCHEMA,
        MetadataObject.Type.TABLE,
    },
    {"owner": "platform"},
)

policy = client.create_policy(
    "retention_30d", "custom", "Thirty day retention", True, content
)
```

</TabItem>
</Tabs>

Built-in Iceberg maintenance policies have fixed content shapes. See
[Iceberg compaction policy](./iceberg-compaction-policy.md),
[Iceberg rewrite manifests policy](./iceberg-rewrite-manifests-policy.md),
[Iceberg snapshot expiration policy](./iceberg-snapshot-expiration-policy.md), and
[Iceberg orphan file removal policy](./iceberg-orphan-file-removal-policy.md). Compaction also has
a helper that builds defaults:

```java
Policy policy = client.createPolicy(
    "nightly_compaction",
    "system_iceberg_compaction",
    "Compaction defaults",
    true,
    PolicyContents.icebergDataCompaction());
```

### List Policies

Listing returns names, or full policy objects when `details=true` is set.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/policies

curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/policies?details=true"
```

</TabItem>
<TabItem value="java" label="Java">

```java
String[] policyNames = client.listPolicies();
Policy[] policies = client.listPolicyInfos();
```

</TabItem>
<TabItem value="python" label="Python">

```python
policy_names = client.list_policies()
policies = client.list_policy_infos()
```

</TabItem>
</Tabs>

### Get a Policy

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/policies/retention_30d
```

</TabItem>
<TabItem value="java" label="Java">

```java
Policy policy = client.getPolicy("retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
policy = client.get_policy("retention_30d")
```

</TabItem>
</Tabs>

### Alter a Policy

Changes are applied as a list in one request.

| Change             | JSON                                                                 | Java                                               |
|--------------------|----------------------------------------------------------------------|----------------------------------------------------|
| Rename             | `{"@type":"rename","newName":"policy_renamed"}`                      | `PolicyChange.rename("policy_renamed")`            |
| Update the comment | `{"@type":"updateComment","newComment":"new_comment"}`               | `PolicyChange.updateComment("new_comment")`        |
| Update the content | `{"@type":"updateContent","policyType":"custom","newContent":{...}}` | `PolicyChange.updateContent("custom", newContent)` |

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X PUT -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "updates": [
    {
      "@type": "updateContent",
      "policyType": "custom",
      "newContent": {
        "customRules": {"retentionDays": 90},
        "supportedObjectTypes": ["CATALOG", "SCHEMA", "TABLE"],
        "properties": {"owner": "platform"}
      }
    }
  ]
}' http://localhost:8090/api/metalakes/test/policies/retention_30d
```

</TabItem>
<TabItem value="java" label="Java">

```java
PolicyContent newContent = PolicyContents.custom(
    ImmutableMap.of("retentionDays", 90),
    ImmutableSet.of(
        MetadataObject.Type.CATALOG,
        MetadataObject.Type.SCHEMA,
        MetadataObject.Type.TABLE),
    ImmutableMap.of("owner", "platform"));

Policy policy = client.alterPolicy(
    "retention_30d", PolicyChange.updateContent("custom", newContent));
```

</TabItem>
<TabItem value="python" label="Python">

```python
from gravitino.api.policy.policy_change import PolicyChange
from gravitino.api.policy.policy_contents import PolicyContents
from gravitino.api.metadata_object import MetadataObject

new_content = PolicyContents.CustomContent(
    {"retentionDays": 90},
    {
        MetadataObject.Type.CATALOG,
        MetadataObject.Type.SCHEMA,
        MetadataObject.Type.TABLE,
    },
    {"owner": "platform"},
)

policy = client.alter_policy(
    "retention_30d", PolicyChange.update_content("custom", new_content)
)
```

</TabItem>
</Tabs>

### Enable or Disable a Policy

Disabling a policy keeps its tag associations, but removes it from object policy lookup results.
It remains available through policy and association listing APIs.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X PATCH -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{"enable": false}' \
  http://localhost:8090/api/metalakes/test/policies/retention_30d
```

</TabItem>
<TabItem value="java" label="Java">

```java
client.disablePolicy("retention_30d");
client.enablePolicy("retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
client.disable_policy("retention_30d")
client.enable_policy("retention_30d")
```

</TabItem>
</Tabs>

### Delete a Policy

Deleting a policy also removes its associations with tags.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X DELETE -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/policies/retention_30d
```

</TabItem>
<TabItem value="java" label="Java">

```java
client.deletePolicy("retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
client.delete_policy("retention_30d")
```

</TabItem>
</Tabs>

## Policy-to-Tag Associations

Create a policy and a tag in the same metalake before associating them. Each policy-to-tag
association has a selector:

| Selector       | Match condition                                                          |
| -------------- | ------------------------------------------------------------------------ |
| `ALL_VALUES`   | The effective tag is present, with or without assignment values.         |
| `TAG_VALUE`    | One effective tag assignment value equals the specified value.           |
| `TAG_VALUES`   | Any effective tag assignment value equals any listed value (OR).         |
| `EXPRESSION`   | Bound tag is present and the boolean expression over effective tags matches. |

The selector belongs to the association, not to the policy or the tag. An existing association
cannot be replaced by another add request. Remove it and add it again to change its selector.

### Associate a Policy with a Tag

This example applies `retention_30d` when the effective `data_domain` tag has the value `finance`.
Create the tag first if it does not exist; see
[Manage tags](./manage-tags-in-gravitino.md#create-a-tag-with-a-value-constraint).

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{"selector": {"type": "TAG_VALUE", "value": "finance"}}' \
  http://localhost:8090/api/metalakes/test/tags/data_domain/policies/retention_30d
```

Use `{"selector": {"type": "ALL_VALUES"}}` to match any assignment of `data_domain`.
To match either `finance` or `risk`, use
`{"selector": {"type": "TAG_VALUES", "values": ["finance", "risk"]}}`.
To match across multiple effective tags with a boolean expression, use
`{"selector": {"type": "EXPRESSION", "expression": "has_tag_value('classification', 'pii') AND (has_tag_value('data_domain', 'finance') OR has_tag_value('data_domain', 'medical'))"}}`.
See [Expression Selector](./policies.md#expression-selector) for the full syntax, quoting rules,
and evaluation semantics.

</TabItem>
<TabItem value="java" label="Java">

```java
PolicyTagAssociation association = client.addPolicyForTag(
    "data_domain", "retention_30d", TagValueSelector.of("finance"));

// Match either named value:
PolicyTagAssociation namedValues = client.addPolicyForTag(
    "data_domain", "retention_30d", TagValuesSelector.of("finance", "risk"));

// Match across multiple effective tags with an expression:
PolicyTagAssociation expressionMatch = client.addPolicyForTag(
    "classification",
    "mask_finance_pii",
    ExpressionSelector.of(
        "has_tag_value('classification', 'pii') AND has_tag_value('data_domain', 'finance')"));

// Match any assignment of data_domain instead:
// client.addPolicyForTag("data_domain", "retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
from gravitino.api.policy.policy_association_selector import TagValueSelector, TagValuesSelector

association = client.add_policy_for_tag(
    "data_domain", "retention_30d", TagValueSelector.of("finance")
)

# Match either named value:
named_values = client.add_policy_for_tag(
    "data_domain", "retention_30d", TagValuesSelector.of("finance", "risk")
)

# Match any assignment of data_domain instead:
# client.add_policy_for_tag("data_domain", "retention_30d")
```

</TabItem>
</Tabs>

Matching is case-sensitive and uses the nearest effective assignment, including inherited values.
A named-values selector does not match a valueless assignment. Repeated values are deduplicated;
each matching policy is returned once, even if several values match. The existing `ALL_VALUES` and
`TAG_VALUE` request and stored JSON formats remain valid.

Upgrade SDKs before reading associations that use `TAG_VALUES` or `EXPRESSION`. Older SDKs can
reject these selectors as unknown types. Existing `ALL_VALUES` and `TAG_VALUE` associations remain
compatible.

The request fails with a conflict if the policy is already associated with the tag.

### List Associations

List associations from either side. By default the response contains names. Set `details=true`
to get policy or tag details together with each association's selector. These lists show direct
associations even when their selectors do not match any object's current tag values.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/tags/data_domain/policies?details=true"

curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/policies/retention_30d/tags?details=true"
```

</TabItem>
<TabItem value="java" label="Java">

```java
PolicyTagAssociation[] policies = client.listPolicyAssociationsForTag("data_domain");
PolicyTagAssociation[] tags = client.listTagAssociationsForPolicy("retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
policies = client.list_policy_associations_for_tag("data_domain")
tags = client.list_tag_associations_for_policy("retention_30d")

for association in policies:
    policy = association.policy()
    tag = association.tag()
    selector = association.selector()
```

</TabItem>
</Tabs>

### Remove an Association

Removing the association stops this policy from being selected through the tag. It leaves the
policy, tag, and tag assignments in place.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X DELETE -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/tags/data_domain/policies/retention_30d
```

</TabItem>
<TabItem value="java" label="Java">

```java
client.removePolicyFromTag("data_domain", "retention_30d");
```

</TabItem>
<TabItem value="python" label="Python">

```python
client.remove_policy_from_tag("data_domain", "retention_30d")
```

</TabItem>
</Tabs>

## Object Operations

Object policies are read-only results derived from effective tags. To change the policies that apply
to an object, associate a policy with a tag and then assign or remove that tag on the object or one
of its ancestors. See [Manage tags in Gravitino](./manage-tags-in-gravitino.md) for tag assignment
operations.

For the `TAG_VALUE("finance")` association above, assign `data_domain=finance` to a table or one
of its ancestors. The nearest assignment of `data_domain` overrides farther assignments of the
same tag. For example, a schema assignment of `data_domain=risk` overrides
`data_domain=finance` on its catalog for every table in the schema. A direct table assignment
overrides both.

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v2+json" \
  -H "Content-Type: application/vnd.gravitino.v2+json" \
  -d '{"tagsToAdd": [{"name": "data_domain", "value": "finance"}]}' \
  http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/tags
```

### List Policies on an Object

The response includes policies derived from effective tags assigned to the object or its ancestors.
With `details=true`, the response returns full policy objects instead of policy names.
Each policy includes an `inherited` field, which is `true` when it matches only through a tag
assigned to an ancestor of the object. Disabled policies do not appear in this result.
Both response modes include `hasInaccessiblePolicies`. Gravitino resolves policies from direct and
inherited tag assignments before authorization filtering, so the flag also covers policies omitted
from inherited associations. The flag reveals only that at least one policy was omitted; it does not
reveal the policy's name, count, details, or inheritance source.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/policies?details=true"
```

If every applicable policy is inaccessible, the response contains an empty list and sets the flag:

```json
{
  "code": 0,
  "policies": [],
  "hasInaccessiblePolicies": true
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
Table customers =
    client.loadCatalog("catalog1")
        .asTableCatalog()
        .loadTable(NameIdentifier.of("schema1", "customers"));
PolicyList<String> nameList = customers.supportsPolicies().listPoliciesWithVisibility();
String[] policyNames = nameList.policies();
boolean omittedPolicies = nameList.hasInaccessiblePolicies();

PolicyList<Policy> detailList = customers.supportsPolicies().listPolicyInfosWithVisibility();
Policy[] policies = detailList.policies();
boolean omittedPolicyDetails = detailList.hasInaccessiblePolicies();
```

The existing `listPolicies()` and `listPolicyInfos()` methods continue to return only the visible
arrays.

</TabItem>
<TabItem value="python" label="Python">

```python
from gravitino import NameIdentifier

customers = (
    client.load_catalog("catalog1")
    .as_table_catalog()
    .load_table(NameIdentifier.of("schema1", "customers"))
)

name_list = customers.supports_policies().list_policies_with_visibility()
policy_names = name_list.policies()
omitted_policies = name_list.has_inaccessible_policies()

detail_list = customers.supports_policies().list_policy_infos_with_visibility()
policies = detail_list.policies()
omitted_policy_details = detail_list.has_inaccessible_policies()

# The existing list_policies() and list_policy_infos() methods continue to
# return only the visible lists.
```

The `inherited` flag on a listed `Policy` is `True` when the policy matches only through a tag
assigned to an ancestor of the object, and `False` when the tag is assigned to the object itself.
It is `None` when the policy is returned outside object lookup, for example from
`client.get_policy(...)`.

</TabItem>
</Tabs>

Interpret the visible list and `hasInaccessiblePolicies` together:

| Visible list | `hasInaccessiblePolicies` | Meaning |
|---|---:|---|
| Empty | `false` | No enabled policy applies to the object. |
| Empty | `true` | All applicable policies are inaccessible. |
| Non-empty | `true` | The response includes visible policies and omits at least one inaccessible policy. |
| Non-empty | `false` | All applicable policies are visible. |
