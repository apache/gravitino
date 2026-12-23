---
title: "Secret Manager"
slug: "/security/secret-manager"
keyword: "security secret manager"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

The secret manager stores connection secrets outside the entity property JSON. A catalog, schema, or fileset password supplied through `secretBindings` or `secretReferences` is persisted as a secret URN. A password placed only in `properties` stays inline, even when the in-memory provider is configured. Load and list responses omit that plaintext.

This is separate from [credential vending](credential-vending.md). Credential vending issues temporary or static credentials when an engine accesses data. The secret manager stores the long-lived secret that Gravitino itself uses to connect, and returns it only through the secrets API.

`gravitino.secret.sensitiveKeyKeywords` decides which property names look sensitive on load and list, and which undeclared names `getSecrets` returns. It does not store a value in the secret manager. See [Sensitive property key matching](../gravitino-server-config.md#sensitive-property-key-matching).

## Server Configuration

Providers are process-wide. Register them in `gravitino.conf`, not in a metalake. The in-memory provider keeps secrets in the server process. It is for development and tests. Values are lost on restart, and the stored bytes are Base64, not encryption.

```properties
gravitino.secret.providers = memory
gravitino.secret.provider.memory.className = org.apache.gravitino.secret.memory.InMemorySecretsProvider
```

| Configuration item                           | Description                                                                                                     | Default value |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------- | ------------- |
| `gravitino.secret.providers`                 | Comma-separated provider instance names.                                                                        | (none)        |
| `gravitino.secret.provider.<name>.className` | `SecretProvider` implementation class for that instance. Required for each name.                                | (none)        |
| `gravitino.secret.provider.<name>.*`         | Extra non-secret settings passed to that instance. `uri` is optional and is not returned by provider discovery. | (none)        |

A provider name must start with a letter or digit and may contain letters, digits, `_`, and `-`. An unknown provider name on a binding or reference is rejected.

## Bindings and References

Two maps mark a property as a secret. The same property key must not appear in both maps, in `properties`, or more than once.

| Map                | Request shape                                                    | What Gravitino stores                                                                                 |
| ------------------ | ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `secretBindings`   | `{ "provider": "<name>", "plaintext": "<secret>" }`              | A write-through URN. Gravitino writes the plaintext into that provider.                               |
| `secretReferences` | `{ "provider": "<name>", "attributes": { "<key>": "<value>" } }` | A URN built from the locator. Gravitino does not write the secret. The provider must already hold it. |

Send locator attributes, not a raw `urn:gravitino-secret:...` string. A binding plaintext must be non-blank and must not be the masked placeholder `******`. `credential-providers` cannot be a secret.

Catalog, schema, and fileset create requests accept these maps. An alter request rotates a secret with `setSecretBinding` or `setSecretReference` inside `updates`. `getSecrets` can also return secrets for a metalake, table, topic, view, or model when those objects already store secret URNs or sensitive plaintext.

## Create and Alter Requests

Connection tests, plaintext reads, and provider discovery use these paths:

| Operation                | Method and path                                                                               |
| ------------------------ | --------------------------------------------------------------------------------------------- |
| Create a catalog         | `POST /api/metalakes/{metalake}/catalogs`                                                     |
| Create a schema          | `POST /api/metalakes/{metalake}/catalogs/{catalog}/schemas`                                   |
| Create a fileset         | `POST /api/metalakes/{metalake}/catalogs/{catalog}/schemas/{schema}/filesets`                 |
| Alter a catalog          | `PUT /api/metalakes/{metalake}/catalogs/{catalog}`                                            |
| Alter a schema           | `PUT /api/metalakes/{metalake}/catalogs/{catalog}/schemas/{schema}`                           |
| Alter a fileset          | `PUT /api/metalakes/{metalake}/catalogs/{catalog}/schemas/{schema}/filesets/{fileset}`        |
| Test before create       | `POST /api/metalakes/{metalake}/catalogs/testConnection`                                      |
| Test an existing catalog | `POST /api/metalakes/{metalake}/catalogs/{catalog}/testConnection`                            |
| Read plaintext secrets   | `GET /api/metalakes/{metalake}/objects/{metadataObjectType}/{metadataObjectFullName}/secrets` |
| List providers           | `GET /api/metalakes/{metalake}/secrets/providers`                                             |

Create a catalog with a write-through password. This request works with the in-memory provider configured above:

```shell
curl -X POST "http://localhost:8090/api/metalakes/{metalake}/catalogs" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc_catalog",
    "type": "relational",
    "provider": "jdbc-mysql",
    "comment": "MySQL catalog",
    "properties": {
      "jdbc-url": "jdbc:mysql://db.example:3306/app",
      "jdbc-user": "app",
      "jdbc-driver": "com.mysql.cj.jdbc.Driver"
    },
    "secretBindings": {
      "jdbc-password": {
        "provider": "memory",
        "plaintext": "db-password"
      }
    }
  }'
```

An external reference uses `secretReferences` on the same create request. The in-memory provider rejects it. The named provider must already hold the secret and must accept external references:

```json
"secretReferences": {
  "ssl-keystore-password": {
    "provider": "<provider>",
    "attributes": {
      "path": "app/ssl-keystore"
    }
  }
}
```

Schema and fileset creates use the same two objects. Schema and fileset alters use the same `@type` values on their own update paths.

Replace a write-through secret:

```shell
curl -X PUT "http://localhost:8090/api/metalakes/{metalake}/catalogs/jdbc_catalog" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      {
        "@type": "setSecretBinding",
        "property": "jdbc-password",
        "provider": "memory",
        "plaintext": "new-db-password"
      }
    ]
  }'
```

Point a property at an external secret. The in-memory provider rejects this update. Use a provider that accepts external references:

```shell
curl -X PUT "http://localhost:8090/api/metalakes/{metalake}/catalogs/jdbc_catalog" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "updates": [
      {
        "@type": "setSecretReference",
        "property": "ssl-keystore-password",
        "provider": "<provider>",
        "attributes": {
          "path": "app/ssl-keystore"
        }
      }
    ]
  }'
```

Remove the secret property with `@type` `removeProperty`. The stored URN is dropped with the property.

## Connection Tests

`POST /api/metalakes/{metalake}/catalogs/testConnection` takes the same body as catalog create, including `secretBindings` and `secretReferences`. Gravitino resolves the secrets in memory and probes the catalog. It does not create the catalog and does not write a secret version.

```shell
curl -X POST "http://localhost:8090/api/metalakes/{metalake}/catalogs/testConnection" \
  -H "Accept: application/vnd.gravitino.v1+json" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "jdbc_catalog",
    "type": "relational",
    "provider": "jdbc-mysql",
    "properties": {
      "jdbc-url": "jdbc:mysql://db.example:3306/app",
      "jdbc-user": "app",
      "jdbc-driver": "com.mysql.cj.jdbc.Driver"
    },
    "secretBindings": {
      "jdbc-password": {
        "provider": "memory",
        "plaintext": "db-password"
      }
    }
  }'
```

A successful probe returns `{ "code": 0 }`. An expected connection failure is also HTTP 200, with a non-zero `code`, `type`, and `message`. Model and generic catalogs do not support connection testing.

`POST /api/metalakes/{metalake}/catalogs/{catalog}/testConnection` probes a catalog that already exists. Omit the body to use the stored configuration. Send the same `{"updates": [...]}` object as the alter request above, including `setSecretBinding` or `setSecretReference`, to probe proposed changes without saving them.

With authorization enabled, the pre-create probe requires `CREATE_CATALOG` or metalake ownership. A probe of the stored configuration requires the same access as loading the catalog. A probe with proposed changes requires ownership, the same as alter. See [Access Control](access-control.md).

## Unresolved Secrets

If a catalog secret can no longer be read, operations that need the catalog connector or its credentials fail with an error that names the property. Listing, disabling, enabling, and dropping the catalog still work.

Secrets are read when the connector or its credentials are initialized, including after a configuration reload, so the error appears then. A connector or credentials already initialized may keep using cached values after the secret becomes unreadable.

With authorization enabled, a table request can return a generic `403 Forbidden` instead. Gravitino needs the connector to resolve the table name before it can check table privileges, and it denies access when that fails. This affects callers whose access depends on a table-level check, including role grants on a metalake, catalog, or schema. Metalake and catalog owners still receive the error that names the property. For other callers, look in the server log for the `Cannot normalize metadata object` warning.

## Plaintext Retrieval

`GET /api/metalakes/{metalake}/objects/{metadataObjectType}/{metadataObjectFullName}/secrets` returns a map of property key to plaintext.

```shell
curl -X GET "http://localhost:8090/api/metalakes/example/objects/catalog/jdbc_catalog/secrets" \
  -H "Accept: application/vnd.gravitino.v1+json"
```

```json
{
  "code": 0,
  "secrets": {
    "jdbc-password": "db-password"
  }
}
```

Supported types are `metalake`, `catalog`, `schema`, `fileset`, `table`, `topic`, `view`, and `model`. The full name uses `.` between name parts, for example `jdbc_catalog.sales.orders` for a table.

The map includes every secret URN, resolved through its provider. Inline plaintext uses two separate rules. A declared hidden property that is not reserved is included even when its name matches none of the sensitive keywords. An undeclared property is included only when its name matches that keyword list. Reserved hidden properties, and declared properties that are not hidden, stay out of this map.

With authorization enabled, a caller who can load the object but lacks `USE_SECRETS` receives HTTP 200 and an empty map. Canonical static credential keys also require `INCLUDE_CREDENTIAL_SECRETS`, or metalake ownership. Missing that privilege omits those keys. It does not return HTTP 403. The privilege table is in [Access Control](access-control.md#governance-and-administrative-privileges).

## Provider Discovery

`GET /api/metalakes/{metalake}/secrets/providers` lists the server-wide registry. The metalake path is only the authorization scope. The response contains each provider's configured name and type, not secret material.

```shell
curl -X GET "http://localhost:8090/api/metalakes/example/secrets/providers" \
  -H "Accept: application/vnd.gravitino.v1+json"
```

```json
{
  "code": 0,
  "providers": [
    {
      "name": "memory",
      "type": "memory"
    }
  ]
}
```

The caller must own the metalake or hold `VIEW_SECRET_PROVIDERS`. Other callers receive HTTP 403.

## Clients

The Java and Python clients send the same request bodies.

| Client | Create                                                                                             | Pre-create connection test                                                                                           |
| ------ | -------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Java   | `GravitinoMetalake.createCatalog`, and the schema and fileset create methods that take secret maps | `GravitinoMetalake.testConnection` and `GravitinoClient.testConnection` with `secretBindings` and `secretReferences` |
| Python | `GravitinoMetalake.create_catalog` and `GravitinoClient.create_catalog`                            | `test_connection_before_create` on both clients                                                                      |

`GravitinoMetalake.testConnection(catalogName)` and `GravitinoMetalake.testConnection(catalogName, changes)` probe an existing catalog. Python `test_connection` does the same. Alter changes use `CatalogChange.setSecretBinding` and `CatalogChange.setSecretReference` in Java, and the matching Python change types.

Method signatures are in the [Java API](pathname:///docs/2.1.0-SNAPSHOT/api/java/index.html) and the [Python API](pathname:///docs/2.1.0-SNAPSHOT/api/python/index.html).

## Related

- [Credential Vending](credential-vending.md), for credentials issued when an engine reads data
- [Access Control](access-control.md), for `USE_SECRETS`, `INCLUDE_CREDENTIAL_SECRETS`, and `VIEW_SECRET_PROVIDERS`
- [Gravitino Server Configuration](../gravitino-server-config.md#sensitive-property-key-matching), for which property names are treated as sensitive
- [Gravitino REST API](https://gravitino.apache.org/docs/latest/api/rest/gravitino-rest-api), for the request schemas
