---
title: "Tags"
slug: "/tags"
keyword: "tag, tags, labels, classification, metadata object, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

A tag is a named label that you create once in a metalake and attach to any number of metadata
objects. A tag carries an optional comment and a set of properties, so it can hold a small amount of
structured detail beyond its name. The same tag can be attached to a catalog, a table, and a single
column at the same time.

Tags travel with the metadata rather than with the data, so a tag applied to a table is visible to
every engine and every client that reaches that table through Gravitino, no matter which system
actually stores it. That makes a tag the practical way to say something once about metadata that
lives in several catalogs at once.

Gravitino stores tags, resolves them down the metadata hierarchy, and shows them wherever the object
appears. Common uses:

- Recording a classification once, on the catalog or schema, and having every table and column
  beneath it carry that classification without further work
- Answering coverage questions across catalogs you do not own, such as which objects anywhere in the
  metalake are marked as personal data
- Carrying a classification that arrived from another catalog through to the engines and clients that
  read metadata from Gravitino
- Marking objects for a downstream consumer to act on, such as a job that reads the tags on an object
  before deciding what to do with it

## Quick Start

**1. Create the tag.** Tags are created from the tag list in the UI. A tag needs a name, and can
also carry a comment and any properties you want to keep with it.

**2. Attach it to an object.** Find the catalog, schema, or table you want to label in the list that
contains it, and click **Associate Tag** in its **Tags** column. Only tags that already exist in the
metalake are offered, so create the tag first and attach it second.

**3. Label a single column.** A table's column list carries its own tag control on each row, so a
tag can sit on one column without applying to the rest of the table.

**4. See where the tag is attached.** Selecting a tag name in the tag list shows the objects it is
attached to directly.

## The Tag Model

### What Can Carry a Tag

A metadata object is identified by a type and a name, with each level below the catalog separated by
a dot. Ten object types can carry a tag.

| Object type      | Name form                                                 |
|------------------|-----------------------------------------------------------|
| `CATALOG`        | `{catalog_name}`                                          |
| `SCHEMA`         | `{catalog_name}.{schema_name}`                            |
| `TABLE`          | `{catalog_name}.{schema_name}.{table_name}`               |
| `VIEW`           | `{catalog_name}.{schema_name}.{view_name}`                |
| `SEMANTIC_MODEL` | `{catalog_name}.{schema_name}.{semantic_model_name}`      |
| `COLUMN`         | `{catalog_name}.{schema_name}.{table_name}.{column_name}` |
| `FILESET`        | `{catalog_name}.{schema_name}.{fileset_name}`             |
| `TOPIC`          | `{catalog_name}.{schema_name}.{topic_name}`               |
| `MODEL`          | `{catalog_name}.{schema_name}.{model_name}`               |
| `FUNCTION`       | `{catalog_name}.{schema_name}.{function_name}`            |

A metalake cannot carry a tag, so there is no single attachment point that covers everything at
once. To reach every object in a catalog, attach the tag to the catalog.

The UI attaches tags to every type in this table except views and functions. For those two, use the
REST API or the Java and Python clients, described at the end of this page.

### Names, Properties, and Assignment Values

A tag name is unique within its metalake and is the identifier used everywhere else, so renaming a
tag changes what every stored request has to ask for.

The server accepts any characters in a name, with these exceptions. Creating or renaming a tag fails
with a 400 error if the name:

- is blank;
- is longer than 128 characters;
- contains a `.`, which is reserved as the qualified-name separator;
- starts with `gravitino_hidden_` in any letter case, which is reserved for internal use.

The server keeps the name exactly as sent, so leading and trailing whitespace is part of the name.
The 128-character limit counts Unicode code points. The default H2 store counts UTF-16 code units
instead, so on H2 a character outside the Basic Multilingual Plane, such as an emoji, uses two of
the 128 units.

The UI create and edit form is stricter. It rejects whitespace and accepts up to 64 characters: the
first an ASCII letter, digit, or underscore, and the rest may also include slashes, equals signs,
and hyphens. A tag whose name breaks this rule, such as one created over the
REST API, cannot be saved from the UI edit form.

A separator convention such as `pii/email` keeps a growing set readable.

In REST paths, percent-encode the raw name as a single path segment, including spaces and `%`
signs. For example, use `pii%2Femail` for `pii/email` and `completion%2050%25` for
`completion 50%`. An unencoded `/` is read as an extra path segment.

Properties are free-form key and value pairs on the tag itself rather than on the attachment, so
every object carrying the tag sees the same values. Properties suit facts about the tag, such as
which team owns it or which external system it came from. Properties do not suit facts about one
tagged object.

Assignment values describe one tag on one object. For example, the same `data_domain` tag can have
the value `finance` on one table and `risk` on another. An assignment can have no value, one value,
or several values. Tags use single-value mode by default: adding a new `risk` value replaces
`finance`. Set the permanent tag property `multiValue=true` to preserve both values through
incremental additions, with a maximum of 10 distinct values per object. Replaying an existing value
is a no-op. See [assignment modes and upgrade guidance](./manage-tags-in-gravitino.md#single-value-and-multi-value-assignments).

When you create a tag, you can choose one of three value constraints:

| Constraint     | Meaning                                                                        |
| -------------- | ------------------------------------------------------------------------------ |
| Any value      | The tag accepts any non-blank string, and can also be assigned without a value |
| No value       | The tag can only be assigned without a value                                   |
| Allowed values | The tag accepts only values from the configured list                           |

Values are case-sensitive strings of up to 256 characters. The constraint cannot be changed after
the tag is created. Tag properties and assignment values are separate: changing a property affects
the tag everywhere, while changing an assignment value affects only that object. Assignment values
can be set and removed in the [UI](#setting-assignment-values), through the REST API, or with the
Java and Python clients.

### Inheritance

An object shows the tags attached to it plus the tags attached to each of its ancestors, so a tag
on a catalog appears on every schema, table, and column beneath it. For catalogs that support
multi-level schemas, the intermediate schemas are ancestors too, so a schema two levels down
inherits from both of the schemas above it.

Each tag appears once, whether it reaches the object through one ancestor or several. A tag attached
directly to the object counts as direct even when an ancestor carries it too.

Assignment values follow the same inheritance path. If a child has no direct assignment for a tag,
it receives the values from the nearest effective ancestor. A direct assignment on the child
overrides the inherited assignment for that tag; its values are not merged with ancestor values.
For example, a table assigned `data_domain = risk` shows only `risk` even when its catalog is
assigned `data_domain = finance`.

The two are distinguishable. In the UI an inherited tag is marked with a lock icon. Over REST, a tag
listing requested with `details=true` carries an `inherited` field on each tag, which a plain listing
of names does not.

A tag that reaches an object only by inheritance cannot be removed there. Detach it from the
ancestor that carries it, which affects every other object beneath that ancestor as well.

Inheritance is resolved when the object is read rather than stored on the object, so attaching a
tag to a catalog takes effect immediately for tables created afterward.

## Working With Tags in the UI

### Managing the Tag Set

The tag list holds every tag in the metalake with its comment and creation time, and can be
searched. A tag can be renamed and its comment and properties edited from there.

Deleting a tag removes it from every object it was attached to. There is no warning about how many
objects that affects and no way to recover the attachments, so check where a tag is used before
deleting one.

### Attaching and Detaching

Tags attach from the object rather than from the tag. Use **Associate Tag** in the **Tags** column of
the list that contains the object: the catalog list for a catalog, the catalog or parent schema page
for a schema, and the schema page for a table, fileset, topic, model, or semantic model. The object's
own page shows its tags but does not edit them.

To detach a tag, click the **X** on it. Inherited tags carry no remove control. Detaching removes the
direct attachment only, so an object still shows a tag it inherits from an ancestor.

Column tags are edited from the column list on the table page. A column shows its own tags plus
everything it inherits from the table, schema, and catalog above it, which is usually most of what
is listed.

### Setting Assignment Values

After you select a tag in **Associate Tag**, the next step depends on the tag's value constraint:

| Constraint     | What to do                                                              |
|----------------|-------------------------------------------------------------------------|
| Any value      | Select **Assign without a value**, or enter a value and click elsewhere |
| No value       | Click elsewhere to attach the tag                                       |
| Allowed values | Select a value from the list and click elsewhere                        |

A tag with a value is shown as `tag=value`, with one label per value. The **X** on a label removes
only that value. Adding a different value replaces the existing one unless the tag has the property
`multiValue=true`.

### Finding Where a Tag Is Used

Selecting a tag name opens a view listing the objects the tag is attached to directly. Inherited
reach is not included, so a tag attached to one catalog lists that catalog rather than the tables
under it. Coverage questions that span a subtree are answered by walking the objects and reading
the tags on each one.

## Permissions

Tag permissions are held on the tag, and apply in addition to permissions on the objects being
tagged.

| Privilege    | Grantable on              | What it allows                              |
|--------------|---------------------------|---------------------------------------------|
| `CREATE_TAG` | Metalake                  | Creating tags in the metalake               |
| `VIEW_TAG`   | Metalake, or a single tag | Reading a tag                               |
| `APPLY_TAG`  | Metalake, or a single tag | Reading a tag and attaching or detaching it |

Altering and deleting a tag are reserved for the metalake owner and the tag owner.
Attaching a tag also requires access to the object being tagged, so a user who can apply a tag
cannot use it to reach an object they could not otherwise see. Tag listings show only the tags that
user is allowed to read.

## Using the API

Tags can be created, attached, and read over REST and through the Java and Python clients, which is
also the only way to tag views and functions today. Endpoints, payload shapes, and worked examples
are in [Manage Tags](./manage-tags-in-gravitino.md).

[Domains](./domains.md) use explicit backing tags to derive business membership from these same
assignments, including catalog/schema inheritance. See
[Manage domains](./manage-domains-in-gravitino.md#backing-tag-operations) for binding conflicts,
tag identity and the separation of Domain and tag permissions.
