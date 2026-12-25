---
title: "Manage Tags"
slug: "/manage-tags-in-gravitino"
keyword: "tag management, tag, tags, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

## Introduction

This page covers the Gravitino API for tags. For what a tag is, which object types can carry one, how inheritance
resolves, and how to work with tags in the UI, see [Tags](./tags.md).

Policies can be associated with tags to govern objects carrying those tags. See
[Policy-to-Tag Associations](./manage-policies-in-gravitino.md#policy-to-tag-associations).

Domains derive membership from explicit backing tags and existing assignments. See
[Manage domains](./manage-domains-in-gravitino.md) for binding, ownership and conflict rules.

## Tag Operations

### Create a Tag

A tag needs a name, and can carry a comment and properties.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "name": "pii",
  "comment": "Personally identifiable information",
  "properties": {"owner": "data-governance"}
}' http://localhost:8090/api/metalakes/test/tags
```

</TabItem>
<TabItem value="java" label="Java">

```java
GravitinoClient client = ...
Tag tag = client.createTag(
    "pii",
    "Personally identifiable information",
    ImmutableMap.of("owner", "data-governance"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag = client.create_tag(
    tag_name="pii",
    comment="Personally identifiable information",
    properties={"owner": "data-governance"})
```

</TabItem>
</Tabs>

### Create a Tag With a Value Constraint

A tag can accept any value, no value, or only values from an allowed list. The constraint mode is
set at creation time; an existing allowed list can be extended with the append-only update.
Omitting `allowedValues` over REST or Python creates an
unrestricted tag; an empty list creates a tag that can only be assigned without a value.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "name": "data_domain",
  "comment": "Business data domain",
  "properties": {"multiValue": "true"},
  "allowedValues": ["finance", "risk", "ml"]
}' http://localhost:8090/api/metalakes/test/tags
```

</TabItem>
<TabItem value="java" label="Java">

```java
Tag tag = client.createTag(
    "data_domain",
    "Business data domain",
    ImmutableMap.of(Tag.PROPERTY_MULTI_VALUE, "true"),
    TagValueConstraint.ofAllowedValues("finance", "risk", "ml"));
```

Use `TagValueConstraint.anyValue()` for an unrestricted tag and
`TagValueConstraint.noValue()` for a tag that cannot carry assignment values.

</TabItem>
<TabItem value="python" label="Python">

```python
tag = client.create_tag(
    tag_name="data_domain",
    comment="Business data domain",
    properties={"multiValue": "true"},
    allowed_values=["finance", "risk", "ml"])
```

</TabItem>
</Tabs>

### Single-Value and Multi-Value Assignments

Tags accept one assignment value per object by default. Assigning a new value replaces the old
value atomically. A request with several distinct values for a single-value tag is rejected unless
all requested values already exist, which preserves legacy batch replays. Submit only the desired
value for replacement. Repeating that same request is a no-op; a batch mixing existing and new values
is rejected without changing the assignment, including when retried.

To opt in to several values, create the tag with `"properties": {"multiValue": "true"}`, or set
the property on an existing tag. For example, Java uses
`TagChange.setProperty(Tag.PROPERTY_MULTI_VALUE, "true")`; Python uses
`TagChange.set_property(Tag.PROPERTY_MULTI_VALUE, "true")`.
The property accepts the strings `true` and `false` (case-insensitive) and defaults to false.
Once true, it cannot be set to false or removed. Other tag properties remain editable.

A multi-value tag permits at most **10 distinct values per object**. Additions are incremental;
duplicates do not consume extra slots. In a combined remove/add request, removals free slots first.
If the final assignment would exceed the limit, the whole request fails without changing any tag.
The limit is enforced across concurrent requests. Each object has its own limit, and nearest-ancestor
inheritance continues to replace the whole assignment rather than merging levels.

Key-only assignments remain supported where the value constraint permits them. Adding a value to a
key-only assignment converts it to a valued assignment. A key-only add over an existing valued
assignment preserves its values and succeeds.

Before resuming assignment writes after upgrading from a version that allowed multiple values by
default, identify tags with existing multi-valued assignments and set `multiValue=true` on those tags
to retain incremental writes. Existing rows remain readable and are not automatically collapsed.
Replaying an existing value preserves the other values; adding a different value while the property
is absent or false replaces them. If any object has more than 10 values, first remove its excess
pairs explicitly. Enabling multi-value mode is rejected until every object meets the limit. Requests
that add or replay values must finish within the limit for each affected tag; removal-only requests
can reduce oversized assignments incrementally.

### List Tags

Listing returns names, or full tag objects when `details=true` is set.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/tags

curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/tags?details=true"
```

</TabItem>
<TabItem value="java" label="Java">

```java
String[] tagNames = client.listTags();
Tag[] tags = client.listTagsInfo();
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag_names = client.list_tags()
tags = client.list_tags_info()
```

</TabItem>
</Tabs>

### Get a Tag

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/tags/pii
```

</TabItem>
<TabItem value="java" label="Java">

```java
Tag tag = client.getTag("pii");
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag = client.get_tag("pii")
```

</TabItem>
</Tabs>

### Alter a Tag

Append allowed values using `TagChange.addAllowedValues("risk", "ml")` in Java or
`TagChange.add_allowed_values("risk", "ml")` in Python. The tag must already have an
allowed-values list. Existing values and assignments are preserved, and duplicate additions
are ignored. Removing allowed values is not supported.

The REST update is `{"@type":"addAllowedValues","values":["risk","ml"]}` in `updates`.
New assignment values, newly added allowed values, and newly supplied policy selector values are
case-sensitive strings of 1 to 256 UTF-16 code units with no leading or trailing whitespace.
Both clients use Unicode White_Space plus control separators U+001C through U+001F as whitespace,
including nonbreaking spaces. Existing definitions, assignments and selectors retain their original
values when read. Strict validation applies to newly supplied values when creating or adding data.
Legacy assignment values can be removed by their exact stored value, without trimming or normalizing them.

Object query value filters match exact, case-sensitive, nonblank values of up to 256 UTF-16 code
units. Leading and trailing whitespace is preserved, so `"finance "` matches a legacy assignment
with that exact value.

Changes are applied as a list in one request.

| Change             | JSON                                                         | Java                                       | Python                                       |
| ------------------ | ------------------------------------------------------------ | ------------------------------------------ | -------------------------------------------- |
| Rename             | `{"@type":"rename","newName":"tag_renamed"}`                 | `TagChange.rename("tag_renamed")`          | `TagChange.rename("tag_renamed")`            |
| Update the comment | `{"@type":"updateComment","newComment":"new_comment"}`       | `TagChange.updateComment("new_comment")`   | `TagChange.update_comment("new_comment")`    |
| Set a property     | `{"@type":"setProperty","property":"key1","value":"value1"}` | `TagChange.setProperty("key1", "value1")`  | `TagChange.set_property("key1", "value1")`   |
| Remove a property  | `{"@type":"removeProperty","property":"key1"}`               | `TagChange.removeProperty("key1")`         | `TagChange.remove_property("key1")`          |
| Add allowed values | `{"@type":"addAllowedValues","values":["risk","ml"]}`        | `TagChange.addAllowedValues("risk", "ml")` | `TagChange.add_allowed_values("risk", "ml")` |

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X PUT -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "updates": [
    {"@type": "updateComment", "newComment": "Reviewed quarterly"},
    {"@type": "setProperty", "property": "owner", "value": "privacy-office"}
  ]
}' http://localhost:8090/api/metalakes/test/tags/pii
```

</TabItem>
<TabItem value="java" label="Java">

```java
Tag tag = client.alterTag(
    "pii",
    TagChange.updateComment("Reviewed quarterly"),
    TagChange.setProperty("owner", "privacy-office"));
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag = client.alter_tag(
    "pii",
    TagChange.update_comment("Reviewed quarterly"),
    TagChange.set_property("owner", "privacy-office"))
```

</TabItem>
</Tabs>

### Delete a Tag

Deletion returns HTTP 409 (`InUseException`) if the tag is assigned to an object or linked to any policy, including a disabled one.
The error shows the number of visible dependencies and up to three names per category.
It indicates when other dependencies are hidden.

Remove the associations first or use `?force=true` in REST, `client.deleteTag("pii", true)`
in Java, or `client.delete_tag("pii", force=True)` in Python. Forced deletion requires
permission to remove every association. If any check fails, the server returns HTTP 403 and
leaves the tag and all its associations intact.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X DELETE -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/tags/pii
```

</TabItem>
<TabItem value="java" label="Java">

```java
client.deleteTag("pii");
```

</TabItem>
<TabItem value="python" label="Python">

```python
client.delete_tag("pii")
```

</TabItem>
</Tabs>

## Object Operations

### Attach and Detach Tags

Both happen in one request, and either list can be omitted. The object type and full name go in the
path, so the same call covers catalogs, schemas, tables, views, columns, filesets, topics, models,
functions, and [Semantic Models](./manage-semantic-model-metadata-using-gravitino.md#tags-and-policies).

Tag names that do not exist in the metalake are ignored instead of failing the request, in either
list. The call returns the tags attached to the object after the change, so compare it with the
names you sent to catch a typo or a tag that was dropped in the meantime.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "tagsToAdd": ["pii"],
  "tagsToRemove": ["unreviewed"]
}' http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/tags

curl -X POST -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" -d '{
  "tagsToAdd": ["pii"]
}' http://localhost:8090/api/metalakes/test/objects/fileset/catalog1.schema1.raw_events/tags
```

</TabItem>
<TabItem value="java" label="Java">

```java
Table customers = ...
customers.supportsTags().associateTags(
    new String[] {"pii"},
    new String[] {"unreviewed"});

Fileset rawEvents = ...
rawEvents.supportsTags().associateTags(new String[] {"pii"}, null);
```

</TabItem>
<TabItem value="python" label="Python">

```python
customers = ...
customers.supports_tags().associate_tags(["pii"], ["unreviewed"])

raw_events = ...
raw_events.supports_tags().associate_tags(["pii"], None)
```

</TabItem>
</Tabs>

:::note
Column tags follow the column's internal id. For tables whose metadata is kept by an external
catalog, such as Hive, Iceberg or JDBC catalogs, a column rename that runs concurrently with a load
or another alter of the same table, on any Gravitino server, can be stored as a dropped column plus
a new one. The renamed column then loses its tags. Avoid loading or altering a table while one of
its columns is being renamed, and check the column's tags after the rename.
:::

### Assign and Remove Tag Values

Adding a tag without a value when the object already carries values succeeds and preserves
those values, even when the tag requires assignment values. This is a successful no-op in both
the v1 tag-name API and the v2 tag-value API; it bypasses the v1 duplicate-assignment check for this
case. Duplicate valueless assignments keep their existing v1 conflict behavior. Adding a value
to an assignment without a value converts it into a valued assignment.

Tag values are updated as pairs of tag name and value. For a tag with `multiValue=true`, adding a
pair preserves the tag's other values. In default single-value mode, adding a new value replaces the
old values; replaying an existing pair is a no-op. Removing a pair removes only that value in either
mode. Omit `value` to represent an assignment without a value. The multi-value examples below assume
the tag has `multiValue=true`. The REST operation uses the v2 media type for the request body.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X POST -H "Accept: application/vnd.gravitino.v2+json" \
  -H "Content-Type: application/vnd.gravitino.v2+json" -d '{
  "tagsToAdd": [
    {"name": "data_domain", "value": "finance"},
    {"name": "data_domain", "value": "risk"},
    {"name": "pii"}
  ],
  "tagsToRemove": [
    {"name": "data_domain", "value": "old"}
  ]
}' http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/tags
```

</TabItem>
<TabItem value="java" label="Java">

```java
Table customers = ...
customers.supportsTags().associateTags(
    new TagValue[] {
      TagValue.of("data_domain", "finance"),
      TagValue.of("data_domain", "risk"),
      TagValue.noValue("pii")
    },
    new TagValue[] {TagValue.of("data_domain", "old")});
```

</TabItem>
<TabItem value="python" label="Python">

```python
customers = ...
customers.supports_tags().assign_tags(
    tags_to_add=[
        {"name": "data_domain", "value": "finance"},
        {"name": "data_domain", "value": "risk"},
        {"name": "pii"},
    ],
    tags_to_remove=[{"name": "data_domain", "value": "old"}])
```

</TabItem>
</Tabs>

The same pair can be added or removed repeatedly without changing the result. A request cannot add
the same tag both with and without values, or include the same pair in both lists. To convert a
valued assignment to a valueless one, remove every active value and add the valueless pair in the
same request. Removing the last value without adding a valueless pair detaches the tag.

### List Tags on an Object

The response includes tags inherited from ancestors. With `details=true` each tag carries an
`inherited` field and its `assignmentValues`, which a plain name listing does not. An empty
`assignmentValues` array means the tag is assigned without a value. `allowedValues` is null for an
unrestricted tag, empty for a valueless-only tag, and otherwise contains the tag's allowed values.
Both response modes include `hasInaccessibleTags`. Gravitino resolves direct and inherited tag
assignments before authorization filtering, so the flag also covers inaccessible inherited tags.
The flag reveals only that at least one tag was omitted; it does not reveal the tag's name, count,
details, or inheritance source.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/tags?details=true"
```

The response includes each tag's definition and assignment details:

```json
{
  "code": 0,
  "tags": [
    {
      "name": "data_domain",
      "comment": "Business data domain",
      "properties": {},
      "allowedValues": ["finance", "risk", "ml"],
      "assignmentValues": ["finance", "risk"],
      "inherited": false
    }
  ],
  "hasInaccessibleTags": false
}
```

If every effective tag is inaccessible, the response contains an empty list and sets the flag:

```json
{
  "code": 0,
  "tags": [],
  "hasInaccessibleTags": true
}
```

</TabItem>
<TabItem value="java" label="Java">

```java
Table customers = ...
TagList<String> nameList = customers.supportsTags().listTagsWithVisibility();
String[] tagNames = nameList.tags();
boolean omittedTags = nameList.hasInaccessibleTags();

TagList<Tag> detailList = customers.supportsTags().listTagsInfoWithVisibility();
Tag[] tags = detailList.tags();
boolean omittedTagDetails = detailList.hasInaccessibleTags();
String[] values =
    tags[0].assignment().map(assignment -> assignment.values()).orElse(new String[0]);
```

The existing `listTags()` and `listTagsInfo()` methods continue to return only the visible arrays.

</TabItem>
<TabItem value="python" label="Python">

```python
customers = ...
name_list = customers.supports_tags().list_tags_with_visibility()
tag_names = name_list.tags()
omitted_tags = name_list.has_inaccessible_tags()

detail_list = customers.supports_tags().list_tags_info_with_visibility()
tags = detail_list.tags()
omitted_tag_details = detail_list.has_inaccessible_tags()
values = tags[0].assignment_values()
```

The existing `list_tags()` and `list_tags_info()` methods continue to return only the visible lists.

</TabItem>
</Tabs>

Interpret the visible list and `hasInaccessibleTags` together:

| Visible list | `hasInaccessibleTags` | Meaning |
|---|---:|---|
| Empty | `false` | The object has no effective tag assignments. |
| Empty | `true` | All effective tag assignments are inaccessible. |
| Non-empty | `true` | The response includes visible tags and omits at least one inaccessible tag. |
| Non-empty | `false` | All effective tag assignments are visible. |

### Get One Tag on an Object

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/objects/table/catalog1.schema1.customers/tags/pii
```

</TabItem>
<TabItem value="java" label="Java">

```java
Tag tag = customers.supportsTags().getTag("pii");
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag = customers.supports_tags().get_tag("pii")
```

</TabItem>
</Tabs>

### List Objects Carrying a Tag

The response lists direct attachments only, so a tag attached to a catalog returns that catalog
rather than the objects beneath it. Pass `value` to return only direct assignments containing that
exact, case-sensitive value. Valueless assignments do not match a value filter. With authorization
enabled, never-published Semantic Model drafts are listed only for callers who can modify the model
or are allowed by `SemanticModelDraftVisibilityPolicy`.

<Tabs groupId='language' queryString>
<TabItem value="shell" label="REST">

```shell
curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  http://localhost:8090/api/metalakes/test/tags/pii/objects

curl -X GET -H "Accept: application/vnd.gravitino.v1+json" \
  "http://localhost:8090/api/metalakes/test/tags/data_domain/objects?value=finance"
```

</TabItem>
<TabItem value="java" label="Java">

```java
Tag tag = client.getTag("pii");
MetadataObject[] objects = tag.associatedObjects().objects();
int count = tag.associatedObjects().count();

Tag domain = client.getTag("data_domain");
MetadataObject[] financeObjects = domain.associatedObjects().objects("finance");
```

</TabItem>
<TabItem value="python" label="Python">

```python
tag = client.get_tag("data_domain")
objects = tag.associated_objects().objects()
finance_objects = tag.associated_objects().objects(value="finance")
```

</TabItem>
</Tabs>
