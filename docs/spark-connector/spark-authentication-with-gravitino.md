---
title: "Spark Authentication"
slug: "/spark-connector/spark-authentication"
keyword: "spark connector authentication basic oauth2 kerberos"
license: "This software is licensed under the Apache License version 2."
---

## Overview

Spark connector supports `simple`, `basic`, `oauth2`, and `kerberos` authentication when accessing Gravitino server.

| Property                     | Type   | Default Value | Description                                                                                                                          | Required |
|------------------------------|--------|---------------|--------------------------------------------------------------------------------------------------------------------------------------|----------|
| spark.sql.gravitino.authType | string | `simple`      | The authentication mechanism for communicating with the Gravitino server. Supported values: `simple`, `basic`, `oauth2`, `kerberos`. | No       |

## Simple Mode

In the simple mode, the username originates from Spark, and is obtained using the following sequences:
1. The environment variable of `SPARK_USER`
2. The environment variable of `HADOOP_USER_NAME`
3. The user login in the machine

## Basic Mode

In Basic mode, the Spark connector authenticates to the Gravitino server using HTTP Basic credentials
against the local user store. The Gravitino server must have Basic authentication enabled. See
[How to authenticate](../security/how-to-authenticate.md#basic-mode) for server-side setup.

| Property                           | Type   | Default Value | Description                                    | Required            |
|------------------------------------|--------|---------------|------------------------------------------------|---------------------|
| spark.sql.gravitino.authType       | string | `simple`      | Set to `basic` to enable Basic authentication. | Yes, for Basic mode |
| spark.sql.gravitino.basic.username | string | (none)        | Username in the local user store.                     | Yes, for Basic mode |
| spark.sql.gravitino.basic.password | string | (none)        | Password for that user.                     | Yes, for Basic mode |

### Basic Configuration Example

```properties
spark.plugins=org.apache.gravitino.spark.connector.plugin.GravitinoSparkPlugin
spark.sql.gravitino.uri=http://localhost:8090
spark.sql.gravitino.metalake=my_metalake
spark.sql.gravitino.authType=basic
spark.sql.gravitino.basic.username=admin
spark.sql.gravitino.basic.password=YourSecureGravitinoPassword
```

## OAuth2 Mode

In the OAuth2 mode, you could use the following configuration to fetch an OAuth2 token to access Gravitino server.

| Property                              | Type   | Default Value | Description                                   | Required             |
|---------------------------------------|--------|---------------|-----------------------------------------------|----------------------|
| spark.sql.gravitino.oauth2.serverUri  | string | None          | The OAuth2 server uri address.                | Yes, for OAuth2 mode |
| spark.sql.gravitino.oauth2.tokenPath  | string | None          | The path of token interface in OAuth2 server. | Yes, for OAuth2 mode |
| spark.sql.gravitino.oauth2.credential | string | None          | The credential to request the OAuth2 token.   | Yes, for OAuth2 mode |
| spark.sql.gravitino.oauth2.scope      | string | None          | The scope to request the OAuth2 token.        | Yes, for OAuth2 mode |

The `spark.sql.gravitino.oauth2.credential` property accepts the following formats:

- `client_secret`
- `client_id:client_secret`

Both use the `client_credentials` grant, so the Spark job acts as a service account. Everything
after the first `:` is the client secret, so a client secret may itself contain `:`.

To request the token on behalf of the user who submitted the job instead of a service account,
select the `password` grant explicitly and provide that user's username and password:

| Property                              | Type   | Default Value        | Description                                          | Required                    |
|---------------------------------------|--------|----------------------|------------------------------------------------------|-----------------------------|
| spark.sql.gravitino.oauth2.grantType  | string | `client_credentials` | The grant type: `client_credentials` or `password`.   | No                          |
| spark.sql.gravitino.oauth2.username   | string | None                 | The username used by the `password` grant.            | Yes, for the password grant |
| spark.sql.gravitino.oauth2.password   | string | None                 | The password used by the `password` grant.            | Yes, for the password grant |

The grant type is independent of the credential, so a client ID such as `password` is not reserved
and existing credentials keep their meaning. The password is sent to the token endpoint verbatim,
so leading and trailing whitespace is significant.

For example, to submit a Spark job as the user `usera`, whose password is `pass:word`:

```shell
spark-sql \
  --conf spark.plugins=org.apache.gravitino.spark.connector.plugin.GravitinoSparkPlugin \
  --conf spark.sql.gravitino.uri=http://localhost:8090 \
  --conf spark.sql.gravitino.metalake=my_metalake \
  --conf spark.sql.gravitino.authType=oauth2 \
  --conf spark.sql.gravitino.oauth2.serverUri=http://localhost:8080 \
  --conf spark.sql.gravitino.oauth2.tokenPath=realms/gravitinorealm/protocol/openid-connect/token \
  --conf spark.sql.gravitino.oauth2.credential=gravitino-client:client-secret \
  --conf spark.sql.gravitino.oauth2.grantType=password \
  --conf spark.sql.gravitino.oauth2.username=usera \
  --conf spark.sql.gravitino.oauth2.password=pass:word \
  --conf spark.sql.gravitino.oauth2.scope=openid
```

`spark.sql.gravitino.authType` defaults to `simple`, so it must be set to `oauth2` for the grant to
be used at all. `tokenPath` is appended to `serverUri`, so it must not start with `/`.

:::caution
Passing a user password through `--conf` exposes it in the shell history, the process list, and the
Spark UI and event logs. Prefer a configuration file that is readable only by the submitting user,
or another secret management mechanism.
:::

The `password` grant only applies to the Gravitino client. Iceberg REST catalogs routed through
Gravitino reuse the OAuth2 client credential, so with `spark.sql.gravitino.iceberg.reuseOAuth2`
left at its default of `true` the job fails fast instead of running as the client identity. To use
the `password` grant with Iceberg REST, set `spark.sql.gravitino.iceberg.reuseOAuth2=false` and
configure `spark.sql.gravitino.iceberg.rest.*` explicitly.

## Kerberos Mode

In kerberos mode, you could use the Spark kerberos configuration to fetch a kerberos ticket to access Gravitino server, use `spark.kerberos.principal`, `spark.kerberos.keytab` to specify kerberos principal and keytab.

The Gravitino server principal has the form `HTTP/$host@$realm`. Keep `$host` consistent with the host in the Gravitino server URI.
Please make sure `krb5.conf` is accessible by Spark, like by specifying the configuration `spark.driver.extraJavaOptions="-Djava.security.krb5.conf=/xx/krb5.conf"`.
