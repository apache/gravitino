---
title: "Glossary"
date: 2023-11-28
license: "This software is licensed under the Apache License version 2."
---

## Business glossary

A glossary term gives a business concept a definition within one metalake. For example, **Order
amount** can mean the value of an order before discounts, expressed in the order currency. A field
can implement that definition, and a metric can use it. Readers can follow those bindings in either
direction. For explanations of Gravitino and infrastructure acronyms, see the [terminology entries](#api).

### Create and publish a term

The examples use Python with `httpx` to call the REST API under the default immediate-publication
policy. Set `GRAVITINO_URI` to the server address, `METALAKE` to an existing test metalake, and
`GRAVITINO_USER` to its owner for this simple-auth example. Use a metalake where the example term
names are available. The walkthrough uses a published `Retail` subdomain of `Sales`, table column
`dw.s.orders.amount`, and metric `volume` in semantic model `dw.s.metrics`. Substitute your own
domain and objects when running it. See [managing domains](./manage-domains-in-gravitino.md).

```pycon
>>> import os
>>> from urllib.parse import quote
>>> import httpx
>>> server = os.environ["GRAVITINO_URI"].rstrip("/")
>>> lake = quote(os.environ["METALAKE"], safe="")
>>> api = f"{server}/api/metalakes/{lake}"
>>> auth = (os.environ["GRAVITINO_USER"], "dummy")
>>> def request(method, path, **kwargs):
...     response = httpx.request(method, f"{api}/{path}", auth=auth, **kwargs)
...     return response.raise_for_status().json()
```

Create a broader term, then save a draft with a definition, synonym, and domain. A term can have
several broader terms. The server derives the inverse `narrower` relation. Use `related` for a
symmetric association between terms outside the same ancestor chain. The server rejects cycles
and hierarchy paths longer than 20 links. A hierarchy read follows only visible terms that match
the requested status. A hidden or filtered term stops traversal along that path.

```pycon
>>> parent = request("POST", "terms", json={"name": "Sales measure"})["term"]
>>> draft = request("POST", "terms", json={
...     "name": "Order amount",
...     "definition": "Value of an order before discounts, in the order currency.",
...     "status": "DRAFT",
...     "synonyms": ["order value"],
...     "broader": [parent["name"]],
...     "domains": ["Retail"],
... })["term"]
>>> draft["name"], draft["status"], draft["domains"]
('Order amount', 'DRAFT', ['Retail'])
```

Names are unique in the metalake after trimming, collapsing whitespace and ignoring case. A name
cannot also be a synonym. Several terms can share a synonym, so a lookup can return multiple
definitions. A term can also carry links, string properties, and an optional unique `sourceRef` for
its identity in an external system.

Create and edit responses include `term.publication`. Its `revisionId` identifies the returned
business revision, and `publishedRevisionId` and `candidateRevisionId` identify the current
published and pending revisions. Under an approval policy, a saved draft has state `DRAFT` and a
submitted candidate has state `SUBMITTED`. Both have term status `DRAFT`. Clients that only read the
legacy fields can fetch the term after writing to see the published definition, if one exists.
Use `revisionToken` for conditional edits. While a rename awaits approval, edit a published
term by its live name. For a term awaiting first publication, use its current candidate name.

With the default policy, omitting `status` creates an `APPROVED` term immediately. Use `DRAFT`
while writing and `DEPRECATED` to keep a retired definition available to human readers. Glossary
MCP tools expose only readable `APPROVED` terms. To publish this draft, send its last
`revisionToken` with the edit. If the term has changed, the server returns HTTP 409. Reload it,
compare the changes, and apply the edit to the new revision if it still makes sense.

```pycon
>>> path = "terms/" + quote(draft["name"], safe="")
>>> approved = request("PUT", path, json={
...     "expectedRevision": draft["revisionToken"],
...     "updates": [{"@type": "setStatus", "status": "APPROVED"}],
... })["term"]
>>> approved["name"], approved["status"]
('Order amount', 'APPROVED')
>>> ancestors = request("GET", path + "/hierarchy", params={"direction": "BROADER"})
>>> [t["name"] for t in ancestors["terms"]]
['Sales measure']
```

To read the term as it was first saved, list its business revisions by its current name and
fetch the revision you need. The list is newest first. Pass the last returned ID as
`beforeRevisionId` to continue. Both requests apply the caller's current permissions.

A revision shows the relationship names saved with it. With authorization or a term visibility
filter enabled, only endpoints that still exist and are visible to the caller appear. Reusing a
deleted endpoint's name does not restore that link. With authorization disabled and no visibility
filter, saved names remain visible after deletion. Older revisions that lack saved names show the
current name of a surviving endpoint and omit deleted endpoints.

```pycon
>>> page = request("GET", path + "/revisions", params={"limit": 2})
>>> page["revisions"]
[2, 1]
>>> request("GET", path + "/revisions/1")["term"]["status"]
'DRAFT'
```

Here the old draft token is already stale. The rejected edit leaves the published definition intact.

```pycon
>>> try:
...     request("PUT", path, json={
...         "expectedRevision": draft["revisionToken"],
...         "updates": [{"@type": "updateDefinition", "newDefinition": "Includes discounts."}],
...     })
... except httpx.HTTPStatusError as error:
...     print(error.response.status_code, error.response.json()["type"])
409 TermVersionConflictException
>>> request("GET", path)["term"]["definition"]
'Value of an order before discounts, in the order currency.'
```

### Edit and read directional relationships

To create a term with direct parts, include their names in the create request, for example
`{"name":"Revenue","contains":["Net revenue"]}`. All parts must already exist and be readable.
If any target is missing or hidden, the request creates neither the term nor its links.

Use `PUT /metalakes/{metalake}/terms/{term}` with the usual `updates` array. For example,
`{"updates":[{"@type":"addContains","contained":"Net revenue"}]}` makes the named term
a direct part of the root. Use `removeContains` with the same field to remove that edge.
Use `setReplacement` with the `replacement` field on a deprecated root to designate an
approved successor. A new assignment replaces the previous successor atomically.
Use `clearReplacement` with the expected successor name to remove that assignment.
Existing asset and metric bindings stay on their original term. When editing a pending
version, send its revision token in the usual `expectedRevision` field.

A reviewer must be able to read the other term in each relationship the candidate adds or removes.
This includes removing a broader term or a related term. If the reviewer cannot read that term,
the candidate stays submitted and the live relationship is preserved. Another authorized reviewer
who can read both terms can publish the same candidate. An edit that leaves a relationship
unchanged can be published without read access to the other term.

Read direct neighbors with `GET /metalakes/{metalake}/terms/{term}/relations?direction=CONTAINS`.
Use `CONTAINED_BY` for the reverse lookup, and `REPLACED_BY` or `REPLACES` for successors or
predecessors. The optional `status` filter applies to the root and the visible neighbors.
Java applications can call this REST endpoint directly. Implementing
`GlossaryOperations.listTermRelations` in the Java client is tracked in
[the Java glossary client issue](https://github.com/apache/gravitino/issues/15549).

### Bind the definition to data

A column that stores the order amount **implements** the term. A metric that aggregates that
amount **uses** it. Attach the term from each target. Send `termsToRemove` on the same endpoint to
unbind it. A request containing both additions and removals takes effect atomically.

```pycon
>>> column = "objects/column/dw.s.orders.amount/terms"
>>> metric = "objects/semantic_model/dw.s.metrics/metrics/volume/terms"
>>> binding = {"termsToAdd": [approved["name"]]}
>>> _ = request("POST", column, json=binding)
>>> _ = request("POST", metric, json=binding)
>>> filters = {"kind": "USED_BY", "types": "SEMANTIC_MODEL"}
>>> bindings = request("GET", path + "/objects", params=filters)
>>> [(b["object"]["fullName"], b["metric"]) for b in bindings["bindings"]]
[('dw.s.metrics', 'volume')]
```

`IMPLEMENTED_BY` supports catalogs, schemas, tables, views, table columns, filesets, topics and
models. Bind a view at the view level. For `USED_BY`, address the metric through its semantic
model and use `SEMANTIC_MODEL` as the type filter. A binding grants no access to its target.

### Find a term or start from an object

Use `match` for an exact name or synonym, or `nameContains` to browse by a literal name fragment.
The `Sales` filter includes its visible subdomains, so it finds the term in `Retail`. The detailed
response identifies which input matched and how.

```pycon
>>> matches = request("GET", "terms", params={
...     "details": "true", "match": "order value", "domain": "Sales",
...     "status": "APPROVED", "bindings": "true",
... })["terms"]
>>> [(t["name"], t["matchedBy"][0]["field"], t["bindingsTruncated"]) for t in matches]
[('Order amount', 'SYNONYM', False)]
```

To go the other way, start at a table and request `children=true` to include its columns.
Check the top-level `terms` for direct bindings and each child's `terms` for bindings on that
column. The same option on a semantic model includes its metrics.

```pycon
>>> reverse = request("GET", "objects/table/dw.s.orders/terms", params={
...     "children": "true", "status": "APPROVED",
... })
>>> [c["name"] for c in reverse["children"]
...  if "Order amount" in [t["name"] for t in c["terms"]]]
['amount']
```

The `bindings=true` option above previews up to 20 visible bindings per matching term. When
`bindingsTruncated` is true, fetch `GET /terms/{term}/objects` for that term.
The endpoint returns all visible matches in one response and accepts `kind` and `types` filters.
A broad lookup can return HTTP 400 with `LookupTooBroadException`. Omit the binding preview,
then fetch bindings for the term you select. Narrow the lookup if it still exceeds the limit.
Agents can use `resolve_business_term` for exact matching and `list_metadata_by_term` for the
full binding list. See the [MCP glossary tools](./gravitino-mcp-server.md#business-glossary-read-only)
and the [Glossary REST specification](./open-api/terms.yaml).

### Access and ownership

With authorization enabled, grant definition privileges on the metalake or on a domain. A term
inherits grants from its governing domain and that domain's current parent. An explicit deny on any of these
scopes or on the metalake overrides an allow for that privilege. The metalake owner can access all terms.

`VIEW_DEFINITION` reads approved and deprecated terms. `CREATE_DEFINITION` includes view, permits
creation, and lets owners edit their own terms and read their drafts. Members of an owning group
qualify. `MANAGE_DEFINITIONS` includes create and view, permits editing other owners' terms, and is
required to delete a visible term. Under deferred publication, a manager can delete a draft
(including an unpublished create) or a deprecated term. Deprecate a live approved term before
deleting it. Under immediate publication, explicitly approving or deprecating
a term also requires management access. With the default policy, omitting the status on creation
publishes an approved term and makes the registered creator its owner.
See [glossary privileges](./security/access-control.md#glossary-privileges).

Each term and Knowledge Base Article belongs to one governing domain. Creating a metalake also
creates its published `General` domain. Omitting the domain or sending an empty `domains` array
assigns the definition to `General`.
Reads only return domains visible to the caller.
Selecting a domain other than `General` also requires Domain read access (`USE_DOMAIN` for a
published domain or `MANAGE_DOMAIN` for a draft). Create a term with effective `CREATE_DEFINITION` at
its destination. To move an existing term,
send `removeDomain` and `addDomain` together in one update. When moving from `General`,
`addDomain` alone selects the new domain. For an immediate move or a draft
move the editor needs effective `CREATE_DEFINITION` at the destination. To clear the domain,
send only `removeDomain` to move the term to `General`. Under an approval policy the editor
can propose moving an approved term, and a steward with effective `MANAGE_DEFINITIONS` at the
destination approves or rejects the proposal. Its published domain applies until approval.
If the destination is deleted before approval, publication fails. A steward with effective
`MANAGE_DEFINITIONS` on the published term can still reject the proposal.

Before upgrading a development database, rename any user-created domain called `General` so its
grants stay with the original domain. Choose one governing domain for each term or article
that has several and remove the other memberships. The 1.3.0-to-2.0.0 upgrade creates a
`General` domain in each existing metalake and assigns definitions without a membership to it. Until a legacy definition has one governing domain, reads retain its stored
memberships and their deny rules. Binding a term to another domain's assets
does not change its governing domain or grant privileges on the term.

For bindings, a caller who can
edit the term can associate it with a readable target. A caller with administrative authority on
the target can associate a readable approved term. For a column, the target check applies to its
table, and for a metric it applies to its semantic model. An empty binding list means the caller
has no visible matches.

### What happens when bound metadata changes?

Bindings follow registered identities. Renaming an object preserves its bindings when its identity
is preserved. Removing a column or metric retires its bindings. Renaming a metric gives it a new
identity, so bind the new metric explicitly. For an external table, a concurrent load during a
column rename can also retire the original column identity. Verify the renamed column's bindings
before relying on them.

External DDL can finish before Gravitino updates its local metadata. After a partial failure, inspect
the external object, reload it in Gravitino, then check bindings from the term and the target.
Reloading an existing table can reconcile removed columns. A dropped table cannot be reloaded to
perform that reconciliation. An external system can also reuse a name without supplying a stable
identity. Verify the current identities on both sides before retrying DDL or reattaching terms.

### Remove the example terms

To retire a term while retaining its definition and bindings, change its status to `DEPRECATED`.
To clean up this walkthrough, delete the two terms you created. Deleting a term removes its
memberships, relationships and bindings.

```pycon
>>> request("DELETE", path)["dropped"]
True
>>> request("DELETE", "terms/" + quote(parent["name"], safe=""))["dropped"]
True
```

## API

- Application Programming Interface, defining the methods and protocols for interacting with a server.

## AWS

- Amazon Web Services, a cloud computing platform provided by Amazon.

## AWS Glue

- A compatible implementation of the Hive Metastore Service (HMS).

## Domain

- A business grouping of metadata within a metalake, derived from an explicit backing tag and
  optionally one level of subdomains. See [Domains](./domains.md).

## GPG/GnuPG

- Gnu Privacy Guard or GnuPG is an open-source implementation of the OpenPGP standard.
  It is usually used for encrypting and signing files and emails.

## HDFS

- **HDFS** (Hadoop Distributed File System) is an open-source distributed file system.
  It is a key component of the Apache Hadoop ecosystem.
  HDFS is designed as a distributed storage solution to store and process large-scale datasets.
  It features high reliability, fault tolerance, and excellent performance.

## HTTP Port

- The port number on which a server listens for incoming connections.

## IP Address

- Internet Protocol address, a numerical label assigned to each device in a computer network.

## JDBC

- Java Database Connectivity, an API for connecting Java applications to relational databases.

## JDBC URI

- The JDBC connection address specified in the catalog configuration.
  It usually includes components such as the database type, host, port, and database name.

## JDK

- The software development kit for the Java programming language.
  A JDK provides tools for compiling, debugging, and running Java applications.

## JMX

- Java Management Extensions provides tools for managing and monitoring Java applications.

## JSON

- JavaScript Object Notation, a lightweight data interchange format.

## JSON Web Token

- See [JWT](#jwt).

## JVM

- A virtual machine that enables a computer to run Java applications.
  A JVM implements an abstract machine that is different from the underlying hardware.

## JVM Instrumentation

- The process of adding monitoring and management capabilities to the [JVM](#jvm),
  primarily to collect performance metrics.

## JVM Metrics

- Metrics related to the performance and behavior of the [Java Virtual Machine](#jvm).
  Some valuable metrics are memory usage, garbage collection, and buffer pool metrics.

## JWT

- A compact, URL-safe representation for claims between two parties.

## KEYS File

- A file containing public keys used to sign previous releases, necessary for verifying signatures.

## PGP Signature

- A digital signature generated using the Pretty Good Privacy (PGP) algorithm.
  The signature is typically used to validate the authenticity of a file.

## REST

- A set of architectural principles for designing networked applications.

## REST API

- Representational State Transfer (REST) Application Programming Interface.
  A set of rules and conventions for building and interacting with Web services using standard HTTP methods.

## SHA256 Checksum

- A cryptographic hash function used to verify the integrity of files.

## SHA256 Checksum File

- A file containing the SHA256 hash value of another file, used for verification purposes.

## SQL

- A programming language used to manage and manipulate relational databases.

## SSH

- Secure Shell, a cryptographic network protocol used for secure communication over a computer network.

## URI

- Uniform Resource Identifier, a string that identifies the name or resource on the internet.

## YAML

- YAML Ain't Markup Language, a human-readable file format often used for structured data.

## Amazon Elastic Block Store (EBS)

- A scalable block storage service provided by Amazon Web Services (AWS).

## Apache Gravitino

- An open-source software platform initially created by Datastrato.
  It is designed for high-performance, geo-distributed, and federated metadata lakes.
  Gravitino can manage metadata directly in different sources, types, and regions,
  providing data and AI assets with unified metadata access.

## Apache Gravitino Configuration File (gravitino.conf)

- The configuration file for the Gravitino server, located in the `conf` directory.
  It follows the standard properties file format and contains settings for the Gravitino server.

## Apache Hadoop

- An open-source distributed storage and processing framework.

## Apache Hive

- An open-source data warehousing software project.
  It provides SQL-like query language for managing and querying large datasets.

## Apache Iceberg

- An open-source, versioned table format for large-scale data processing.

## Apache Iceberg Hive Catalog

- The **Iceberg Hive catalog** is a metadata service designed for the Apache Iceberg table format.
  It allows external systems to interact with an Iceberg metadata using a Hive metastore thrift client.

## Apache Iceberg JDBC Catalog

- The **Iceberg JDBC catalog** is a metadata service designed for the Apache Iceberg table format.
  It enables external systems to interact with an Iceberg metadata service using [JDBC](#jdbc).

## Apache Iceberg REST Catalog

- The **Iceberg REST Catalog** is a metadata service designed for the Apache Iceberg table format.
  It enables external systems to interact with Iceberg metadata service using a [REST API](#rest-api).

## Apache License Version 2

- A permissive, open-source software license written by The Apache Software Foundation.

## Authentication Mechanism

- The method used to verify the identity of users and clients accessing a server.

## Binary Distribution Package

- A software package containing the compiled executables for distribution and deployment.

## Catalog

- A collection of metadata from a specific metadata source.

## Catalog Provider

- The specific system or technology used to store and manage metadata catalogs.

## Columns

- The individual fields or attributes of a table.
  Each column has properties like name, data type, comment, and nullability.

## Continuous Integration (CI)

- The practice of automatically building and testing code changes when they are committed to version control.

## Dependencies

- External libraries or modules required by a project for its compilation and features.

## Distribution

- A packaged and deployable version of the software.

## Docker

- A platform for developing, shipping, and running applications in containers.

## Docker Container

- A lightweight, standalone package that includes everything needed to run the software.
  A container compiles an application with its dependencies and runtime for distribution.

## Docker Hub

- A cloud-based registry service for Docker containers.
  Users can publish, browse and download containerized software using this service.

## Docker Image

- A lightweight, standalone package that includes everything needed to run the software.
  A Docker image typically comprises the code, runtime, libraries, and system tools.

## Dockerfile

- A configuration file for building a Docker image.
  A Dockerfile contains instructions to build a standard image for distributing the software.

## Dropwizard Metrics

- A Java library for measuring the performance of applications and providing support for various metric types.

## Environment Variables

- Variables used to customize the runtime configuration for a process.

## Geo-distributed

- The distribution of data or services across multiple geographic locations.

## Git

- A distributed version control system used for tracking software artifacts.

## GitHub

- A web-based platform for version control and community collaboration using Git.

## GitHub Actions

- A continuous integration and continuous deployment (CI/CD) service provided by GitHub.
  GitHub Actions automate the build, test, and deployment workflows.

## GitHub Labels

- Labels assigned to GitHub issues or pull requests for organization or workflow automation.

## GitHub Pull Request

- A proposed change to a GitHub repository submitted by a user.

## GitHub Repository

- The location where GitHub stores a project's source code and related files.

## GitHub Workflow

- A series of automated steps triggered by specific events on a GitHub repository.

## Gradle

- An automation tool for building, testing, and deploying projects.

## Gradlew

- A Gradle wrapper script used to execute Gradle commands.

## Hashes

- Cryptographic hash values generated from some data.
  A typical use case is to verify the integrity of a file.

## Headless

- A system without a local console.

## Identity Fields

- Fields in tables that define the identity of the records.
  In the scope of a table, the identity fields are used as the unique identifier of a row.

## Integration Tests

- Tests that ensure software correctness and compatibility when integrating components into a larger system.

## Java Database Connectivity (JDBC)

- See [JDBC](#jdbc)

## Java Development Kits (JDKs)

- See [JDK](#jdk)

## Java Management Extensions

- See [JMX](#jmx)

## Java Toolchain

- A Gradle feature for detecting and managing JDK versions. 

## Java Virtual Machine

- See [JVM](#jvm)

## Key Pair

- A pair of cryptographic keys, including a public key used for verification and a private key used for signing.

## Lakehouse

- **Lakehouse** is a modern data management architecture that combines elements of data lakes and data warehouses.
  It aims to provide a unified platform for storing, managing, and analyzing both raw unstructured data
  (similar to data lakes) and curated structured data.

## Manifest

- A list of files and their associated metadata that collectively define the structure and content of a release or distribution.

## Merge Operation

- A process in Iceberg that involves combining changes from multiple snapshots into a new snapshot.

## Metalake

- The top-level container for metadata. 
  Typically, a metalake is a tenant-like mapping to an organization or a company.
  All the catalogs, users, and roles are associated with one metalake. 

## Metastore

- A central repository that stores metadata for a data warehouse.

## Module

- A distinct and separable part of a project.

## Open Authorization / OAuth

- A standard protocol for authorization that allows third-party applications to authenticate a user.
  The application doesn't need to access the user credentials.

## OrbStack

- A tool mentioned as an alternative to Docker for macOS when running Gravitino integration tests.

## Private Key

- A confidential key used for signing, decryption, or other operations that should remain confidential.

## Properties

- Configurable settings and attributes associated with catalogs, schemas, and tables.
  The property settings influence the behavior and storage of the corresponding entities.

## Protocol Buffers (Protobuf)

- A method developed by Google for serializing structured data, similar to XML or JSON.
  It is often used for efficient and extensible communication between systems.

## Public Key

- An openly shared key used for verification, encryption, or other operations intended for public knowledge.

## Representational State Transfer

- See [REST](#rest)

## RocksDB

- An open source key-value storage database.

## Schema

- A logical container for organizing tables in a database.

## Secure Shell

- See [SSH](#ssh)

## Security Group

- A virtual firewall for your instance to control inbound and outbound traffic.

## Serde

- A serialization/deserialization library.
  It can transform data between a tabular format and a format suitable for storage or transmission.

## Snapshot

- A point-in-time capture of the state of an Iceberg table, representing a specific version of the table.

## Sort Order

- The arrangement of data within a Hive table, specified by expression or direction.

## Spotless

- A tool or process used to enforce code formatting standards and apply automatic formatting to code.

## Structured Query Language

- See [SQL](#sql)

## Table

- A structured set of data elements stored in columns and rows.

## Thrift

- A network protocol used for communication with Hive Metastore Service (HMS).

## Token

- A **token** in the context of computing and security is a small, indivisible unit of data. 
  Tokens play a crucial role in various domains, including authentication and authorization.

## Trino

- A query engine for big data processing.

## Trino Connector

- A connector module for integrating Gravitino with Trino.

## Ubuntu

- A Linux distribution based on Debian, widely used for cloud computing and servers.

## Unit Test

- A type of software testing where individual components or functions of a program are tested.
  Unit tests help to ensure that the component or function works as expected in isolation.

## Verification

- The process of confirming the authenticity and integrity of a release.
  This is usually done by checking its signature and associated hash values.

## Web UI

- A graphical interface accessible through a web browser.
