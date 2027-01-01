---
title: "Filesets"
slug: "/filesets"
keyword: "fileset, files, storage location, GVFS, Gravitino"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

A fileset is a named pointer to files. Where a table describes rows and columns, a fileset describes
a location, so unstructured and semi-structured data gets the same treatment as everything else in
the catalog: a name, a place in the hierarchy, tags, policies, and an owner.

The point is indirection. Code that reads a fileset by name does not carry a bucket path, so moving
data between clusters or storage systems changes the fileset rather than every job that reads it.

That indirection is delivered by the Gravitino Virtual File System, or GVFS. GVFS is a filesystem
implementation that resolves a fileset name to its storage location and then reads and writes
through to the underlying system, whether that is HDFS, S3, GCS, ADLS, or OSS. Paths take the form
`gvfs://fileset/{catalog_name}/{schema_name}/{fileset_name}`, so a Spark job, a pandas script, or a
Hadoop shell command reads a catalog name rather than a bucket URL.

GVFS comes in two implementations. The Java one implements the Hadoop Compatible File System
interface, so anything that already speaks HDFS paths works, and it requires Hadoop 3.3.1 or later.
The Python one is built on fsspec, so it works with pandas, PyArrow, and anything else in that
ecosystem. There is also a FUSE implementation for mounting a fileset as a local directory.

:::note
The FUSE implementation (`gvfs-fuse`) is deprecated. It is excluded from the Gradle build and
receives no further development or support; use the Java or Python GVFS implementation instead.
:::

Credentials are the other half of it. A caller reaching storage through GVFS can be given
short-lived credentials vended by Gravitino rather than holding long-lived cloud keys of its own,
which is what makes the indirection a governance boundary rather than only a convenience. See
[Credential vending](./security/credential-vending.md).

Filesets live in a schema inside a fileset catalog. Gravitino manages that catalog itself rather
than federating an external one, so no provider is needed when creating it.

## Quick Start

**1. Create a fileset catalog and schema.** See
[Catalogs and Schemas](./catalogs-and-schemas.md). A fileset catalog usually carries a base
`location`, and schemas can narrow it further.

**2. Create the fileset.** Give it a name, a type, and a storage location. Choose `MANAGED` to let
Gravitino manage the data lifecycle, or `EXTERNAL` to retain the data when the fileset is dropped.
Pointing at an existing path does not automatically make a fileset external.
An existing empty directory can be adopted as `MANAGED`; when filesystem operations are enabled,
adopting an existing non-empty directory requires `allow-existing-location-as-managed=true`.

**3. Read it by name.** Engines reach the files through GVFS or the client rather than the raw path.
See [How to use GVFS](./how-to-use-gvfs.md).

## The Fileset Model

### Managed and External

With filesystem operations enabled, Gravitino creates missing directories for both managed and
external filesets. The fileset type determines what happens on drop.

- Dropping a managed fileset recursively deletes every resolved fileset directory and its contents,
  including directories derived from schema or catalog locations. The drop is refused if another
  fileset uses [an overlapping location](#overlapping-storage-locations).
- Dropping an external fileset removes only its metadata and preserves data at every location.

With filesystem operations enabled, a managed fileset can use an existing empty directory.
To use a non-empty directory, register it as an external fileset or set
`allow-existing-location-as-managed=true` to let Gravitino delete the existing data on drop.
With `disable-filesystem-ops=true`, creating and dropping either type changes only its metadata.

An existing fileset can be converted between the two types using
[`FilesetChange.updateType`](./manage-fileset-metadata-using-gravitino.md#change-the-fileset-type).
Conversion changes metadata only and preserves its identity, locations, and files. Converting to
external relinquishes management of the data; converting to managed accepts deletion of the data
when the fileset is dropped. With `disable-filesystem-ops=true`, dropping a fileset removes only
its metadata, even after conversion to `MANAGED`.

### Storage Locations

A fileset has at least one named storage location. A location supplied without a name is recorded
as `unknown`. With a single location, Gravitino selects it as the default. With multiple resolved
names, set `default-location-name` to one of them. GVFS uses this default unless the reader
[selects another location](./how-to-use-gvfs.md#examples).

Several locations on one fileset is how the same logical dataset is described across clusters or
regions, with readers selecting the one they should use rather than each carrying its own path.

Filesets inherit locations by name from their schema and catalog. See
[how fileset locations are resolved](./fileset-catalog.md#how-fileset-locations-are-resolved).

A location can be a template rather than a fixed path. Placeholders such as `{{catalog}}`,
`{{schema}}`, `{{user}}`, and `{{project}}` are filled in when the fileset is created, with values
supplied by `placeholder-` properties. One catalog-level template then generates a consistent
directory layout for every fileset created beneath it, rather than each one being spelled out by
hand.

### Overlapping Storage Locations

Two storage locations overlap if they are the same path, or if one of them is inside the other.
Sibling directories, such as `/data/a` and `/data/ab`, do not overlap. Deleting the files of a
managed fileset also deletes whatever other filesets keep under the same paths, so Gravitino
checks for overlaps when data is about to be deleted and when an overlap is about to appear.

#### Drops

Dropping a managed fileset, dropping a schema with cascade, and force dropping a catalog are refused
with an in-use error (HTTP 409, code 1010) if one of the locations to be deleted overlaps the
location of another fileset, whatever its type. The one exception is a `MANAGED` fileset that is
part of the same drop. The message names the filesets you are allowed to load and counts the others;
ask the metalake owner about those.

The whole drop is checked before anything is deleted, so nothing is deleted if that check refuses it.
A cascading or force drop then checks each fileset again right before deleting its files. If an
overlapping fileset was registered in the meantime, the drop is refused partway: the filesets dropped
before that stay deleted, and the others are kept. Resolve the overlap and retry the drop.

Depending on which data should survive, resolve a refused drop as follows:

- If the overlapping fileset is `EXTERNAL` and may lose its data together with the managed one, drop
  the `EXTERNAL` fileset first. This removes only its metadata.
- If two `MANAGED` filesets overlap, [convert one of them](./manage-fileset-metadata-using-gravitino.md#change-the-fileset-type)
  to `EXTERNAL` and drop it. This preserves its files.
- If an overlapping `EXTERNAL` fileset must keep its data, convert the `MANAGED` fileset to
  `EXTERNAL`, drop it, and remove the files that nothing uses anymore by hand.

The `MANAGED` filesets of one cascading drop do not block each other, because their data is deleted
anyway. An `EXTERNAL` fileset in the drop does block it: **to delete data that an `EXTERNAL` fileset
shares with a `MANAGED` one, drop the `EXTERNAL` fileset first.** `EXTERNAL` filesets that only
overlap each other block nothing. Force dropping a metalake is never refused. Dropping an `EXTERNAL`
fileset is never refused. Catalogs with `disable-filesystem-ops=true` delete no files, so their
drops are not checked, but their filesets still block the drops of other catalogs.

#### Creates and Type Conversions

Creating a fileset, or converting an `EXTERNAL` fileset to `MANAGED`, can introduce an overlap
between a managed fileset and another one. By default such a request is accepted and the server logs
a warning. Set
[`gravitino.fileset.rejectOverlappingStorageLocations`](./gravitino-server-config.md#fileset-storage-locations)
to `true` to reject it as an illegal argument instead. `EXTERNAL` filesets may always overlap each
other, and converting a fileset to `EXTERNAL` is never checked. Catalogs with
`disable-filesystem-ops=true` do not check their own creates and conversions.

#### Cost

Creating a fileset, converting an `EXTERNAL` fileset to `MANAGED`, and dropping a single `MANAGED`
fileset scan the storage locations of all filesets of the metalake, in the default mode as well.
With a local MySQL database, that takes roughly 45 ms for 10,000 filesets and 550 ms for 100,000,
which adds up when filesets are registered in bulk. Catalogs with `disable-filesystem-ops=true` do
not check their own creates and drops.

#### Limits

These checks do not make it safe to share storage between unrelated data:

- Only the filesets of one metalake are compared. A drop can still delete the data of a table, of a
  fileset of another metalake, or of anything else under the same path.
- Locations are compared as written, after normalizing equivalent schemes such as `s3` and `s3a`,
  and default ports. Different names for the same storage are not recognized, for example an HDFS
  nameservice and the host name of a NameNode.
- Endpoints and other connection settings are not compared, because different endpoints often address
  the same storage. If two independent storage systems use the same bucket name or nameservice and
  overlapping paths, for example two MinIO services that both have `s3a://warehouse/data`, a drop that
  would be safe is refused. To drop such a managed fileset, convert it to `EXTERNAL`, drop it, and
  remove its files by hand.
- A drop does not block new filesets. A fileset registered after the drop's last check and before
  its files are deleted is not protected if its creation is not checked (in the default mode, or in
  a catalog with `disable-filesystem-ops=true`), or if it was checked before the dropped fileset was
  registered or converted to `MANAGED`. In a cascading drop, this also applies to a fileset whose
  registration was already in progress when the cascade started. The latter relies on the database
  assigning increasing IDs, which a database with several writable nodes may not do.
- Even when rejection is enabled, overlapping filesets that are created or converted at the same time
  may both be accepted. Drops protect their data once both are registered.
- Two overlapping managed filesets that are dropped at the same time can both be refused. Retry one
  of them.
- `MANAGED` filesets removed by the same cascading drop do not protect each other. If the drop fails
  partway, a fileset that was not removed yet stays, but data it shared with a removed fileset is
  gone.
- A `MANAGED` fileset of a cascading drop that is converted to `EXTERNAL` after the initial check
  may not be protected: its data can be deleted with the other `MANAGED` filesets of the drop. This
  can happen in a schema cascade, and in a force drop of a catalog if another server makes the
  conversion.
- Force dropping a catalog removes its privileges from the authorization plugin after the check of the
  whole drop and before any files are deleted. If the drop is refused or fails after that, for example
  because another server registered an overlapping fileset in between, the catalog stays but those
  privileges are already removed. Resolve the conflict and retry the drop.

#### Find Existing Overlaps

The following query on the Gravitino database lists the pairs of overlapping filesets of which at
least one is `MANAGED`. It works on H2, MySQL, and PostgreSQL, and reports the fileset with the outer
location first. It compares locations textually, so it does not find overlaps between different
spellings of the same storage, such as `s3://` and `s3a://`. It compares every pair of filesets of a
metalake, which can take long on a large deployment.

```sql
SELECT m.metalake_name,
       c1.catalog_name AS outer_catalog, s1.schema_name AS outer_schema,
       f1.fileset_name AS outer_fileset, f1.type AS outer_type, v1.storage_location AS outer_location,
       c2.catalog_name AS inner_catalog, s2.schema_name AS inner_schema,
       f2.fileset_name AS inner_fileset, f2.type AS inner_type, v2.storage_location AS inner_location
FROM fileset_meta f1
JOIN fileset_version_info v1
  ON v1.fileset_id = f1.fileset_id AND v1.version = f1.current_version AND v1.deleted_at = 0
JOIN fileset_meta f2
  ON f2.metalake_id = f1.metalake_id AND f2.fileset_id <> f1.fileset_id AND f2.deleted_at = 0
JOIN fileset_version_info v2
  ON v2.fileset_id = f2.fileset_id AND v2.version = f2.current_version AND v2.deleted_at = 0
JOIN metalake_meta m ON m.metalake_id = f1.metalake_id
JOIN catalog_meta c1 ON c1.catalog_id = f1.catalog_id AND c1.deleted_at = 0
JOIN schema_meta s1 ON s1.schema_id = f1.schema_id AND s1.deleted_at = 0
JOIN catalog_meta c2 ON c2.catalog_id = f2.catalog_id AND c2.deleted_at = 0
JOIN schema_meta s2 ON s2.schema_id = f2.schema_id AND s2.deleted_at = 0
WHERE f1.deleted_at = 0
  AND (f1.type = 'MANAGED' OR f2.type = 'MANAGED')
  AND SUBSTRING(CONCAT(TRIM(TRAILING '/' FROM v2.storage_location), '/'),
                1, CHAR_LENGTH(CONCAT(TRIM(TRAILING '/' FROM v1.storage_location), '/')))
      = CONCAT(TRIM(TRAILING '/' FROM v1.storage_location), '/')
  AND (TRIM(TRAILING '/' FROM v1.storage_location) <> TRIM(TRAILING '/' FROM v2.storage_location)
       OR f1.fileset_id < f2.fileset_id)
ORDER BY m.metalake_name, outer_location, inner_location;
```

### Properties

Properties are free-form, with `default-location-name` and the `location-{name}` keys reserved for
placement. Everything else is yours, and travels with the fileset.

## Working With Filesets in the UI

Opening a fileset catalog lists its schemas and the filesets inside them. A fileset shows its type,
its storage locations, and its properties.

Filesets display the tags they carry, including inherited ones, but cannot be tagged from the UI
today. Attaching a tag to a fileset goes through the API.

## Permissions

| Privilege        | Grantable on                          | What it allows              |
|------------------|---------------------------------------|-----------------------------|
| `CREATE_FILESET` | Metalake, catalog, or schema          | Creating filesets           |
| `READ_FILESET`   | Metalake, catalog, schema, or fileset | Reading a fileset's files   |
| `WRITE_FILESET`  | Metalake, catalog, schema, or fileset | Writing a fileset's files   |

Granting at a wider scope covers everything beneath it. Dropping a fileset is reserved for the
metalake owner and the object owner.

## Using the API

Filesets can be created, listed, altered, and dropped over REST and through the Java and Python
clients. Endpoints, payload shapes, and worked examples are in
[Manage Fileset Metadata](./manage-fileset-metadata-using-gravitino.md).
