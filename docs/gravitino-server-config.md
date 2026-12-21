---
title: "Gravitino Server Configuration"
slug: "/gravitino-server-config"
keywords:
  - configuration
license: "This software is licensed under the Apache License version 2."
---

## Introduction

The Apache Gravitino server reads `conf/gravitino.conf` at startup. Almost every property has a
default, so the server starts with an empty file, and most deployments change only a handful of
them. The exception is `gravitino.authorization.serviceAdmins`, which you must set once you turn
authorization on.

This page covers the server itself. Catalog properties, which configure an individual catalog
rather than the server, are covered further down. Properties for the auxiliary services live with
those services: see [Iceberg REST Catalog Service](iceberg-rest-service.md) and
[Security](security/how-to-authenticate.md).

## Quick Start

### Development

The defaults are already right for local work. The server listens on `0.0.0.0:8090` and keeps its
metadata in an embedded H2 database, so no configuration is needed:

```shell
${GRAVITINO_HOME}/bin/gravitino.sh start
```

One property is still worth setting. By default, H2 writes its database files to
`${GRAVITINO_HOME}/data/jdbc`, which is inside the unpacked distribution. Upgrading Gravitino
means unpacking a new distribution, so the metadata sits in the very directory you are about to
replace or abandon. Move it somewhere the upgrade does not touch:

```text
# conf/gravitino.conf
gravitino.entity.store.relational.storagePath = /var/lib/gravitino/data/jdbc
```

Nothing here is authenticated. The default `simple` authenticator takes whatever username the
client sends, the server speaks plain HTTP, and authorization is off, so every caller can do
everything. Together with H2, for which Gravitino makes no consistency or durability guarantee,
that makes this configuration unfit for anything but local work.

### Production

A production server keeps metadata in MySQL or PostgreSQL, authenticates its callers, enforces
authorization, and writes an audit log:

```text
# conf/gravitino.conf
# Entity store
gravitino.entity.store.relational.jdbcUrl      = jdbc:mysql://{db_host}:3306/{database}
gravitino.entity.store.relational.jdbcDriver   = com.mysql.cj.jdbc.Driver
gravitino.entity.store.relational.jdbcUser     = {username}
gravitino.entity.store.relational.jdbcPassword = {password}

# Transport
gravitino.server.webserver.enableHttps      = true
gravitino.server.webserver.keyStorePath     = /etc/gravitino/tls/server.jks
gravitino.server.webserver.keyStorePassword = {keystore_password}
gravitino.server.webserver.managerPassword  = {manager_password}

# Authentication
gravitino.authenticators                            = oauth
gravitino.authenticator.oauth.jwksUri               = {jwks_uri}
gravitino.authenticator.oauth.tokenValidatorClass   = org.apache.gravitino.server.authentication.JwksTokenValidator
gravitino.authenticator.oauth.serviceAudience       = {audience}
gravitino.authenticator.oauth.principalFields       = preferred_username,email,sub

# Authorization
gravitino.authorization.enable        = true
gravitino.authorization.serviceAdmins = {admin_user}

# Audit log
gravitino.audit.enabled = true

# Entity cache
gravitino.cache.enabled        = true
gravitino.cache.implementation = caffeine
gravitino.cache.lockSegments   = 16
gravitino.cache.enableStats    = true
```

Only `gravitino.cache.enableStats` changes behavior here; it logs hit count, miss count, and load
failures every five minutes, which is what makes a cache problem visible in production. The three
lines above it restate defaults, and are spelled out so the cache configuration is reviewable in
one place rather than inferred from its absence. Raise `lockSegments` above the default if the
server runs hot enough for cache lock contention to show up in profiles.

Four things this block depends on:

**The database schema is not created for you.** Initialize it and put the JDBC driver jar in
`${GRAVITINO_HOME}/libs/` before the first start. See
[Relational Backend Storage](how-to-use-relational-backend-storage.md).

**HTTPS replaces HTTP rather than joining it.** A server with `enableHttps` set no longer serves
plain HTTP, so clients and the Web UI must move to `httpsPort`, which defaults to `8433`. See
[HTTPS](security/how-to-use-https.md).

**The authenticator is one line, its provider is not.** The block above validates JWTs against a
JWKS endpoint, which is the common case for an external identity provider. Static sign keys,
Kerberos, and the OIDC login flow for the Web UI each take a different set of properties. See
[How to Authenticate](security/how-to-authenticate.md), or
[Local users and groups](security/local-users-and-groups.md) to keep users and groups in
Gravitino's own metadata store instead of an external provider.

**`gravitino.authorization.serviceAdmins` has no default.** It is the one property here that
Gravitino will not fill in for you, and enabling authorization without it fails at startup. What
those admins and everyone else may then do is the subject of
[Access Control](security/access-control.md).

Give the JVM more than the 1 GB it takes by default:

```shell
export GRAVITINO_MEM="-Xms4g -Xmx4g -XX:MaxMetaspaceSize=1g"
```

### Docker

The Gravitino image does not simply run the server against the configuration file you give it. At
startup the entrypoint rewrites `conf/gravitino.conf`, applying its own defaults over roughly two
dozen properties and then applying any supported environment variables. Configure the container
through environment variables:

```shell
docker run --rm -d \
  -p 8090:8090 \
  -e GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_URL="jdbc:postgresql://{db_host}:5432/{database}" \
  -e GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_DRIVER="org.postgresql.Driver" \
  apache/gravitino:{tag}
```

To supply a configuration file instead, for example from a Kubernetes ConfigMap, disable the
rewrite with `SKIP_CONFIG_REWRITE=true`. See
[Container Configuration](#container-configuration) for what the rewrite does and which variables
it recognizes.

### Running More Than One Server

Servers behind a load balancer share the entity store but keep local caches. Each server polls the
entity change log and invalidates entries that another server has modified. The default poll
interval is three seconds. The poller delivers each incremental batch to registered listeners
and advances its cursor. Bounded recent-history replay is enabled by default and can repeat event
IDs for listeners opting into replay, including the built-in cache listeners. A listener that
cannot invalidate a key must clear its local cache. The poller logs query and listener failures
and continues polling. Monitor the
[entity change log metrics](metrics.md#entity-change-log-metrics), especially record lag, time
since the last successful poll, listener failures, and fallback clears. Point the load balancer's
health check at `GET /health/ready` so a server that has lost its database stops receiving traffic.

Jobs run by the default `local` job executor keep their output in `gravitino.job.stagingDir`. Put
that directory on storage shared by all servers, for example an NFS mount, so that a request for a
job's output can be served by any server. Otherwise only the server that ran the job can return
it, and the others return empty output. See [Local Job Executor](local-job-executor.md). The
[Kubernetes job executor](k8s-job-executor.md) keeps no job state on the servers, so any server can
return a job's output.

## Server Configuration

Every property in this section belongs in `${GRAVITINO_HOME}/conf/gravitino.conf`, one
`property = value` pair per line. The server reads the file once, at startup, so a change
takes effect on the next restart. A Default Value of `(empty)` means the property exists with an
empty string or list; `(none)` means it has no default at all.

### Serving Requests

#### HTTP Server

| Configuration Item                                     | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Default Value                             |
| ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `gravitino.server.webserver.host`                      | The address the server binds to.                                                                                                                                                                                                                                                                                                                                                                                                                                              | `0.0.0.0`                                 |
| `gravitino.server.webserver.httpPort`                  | The port the server listens on.                                                                                                                                                                                                                                                                                                                                                                                                                                               | `8090`                                    |
| `gravitino.server.webserver.minThreads`                | Minimum threads in the Jetty thread pool. Values below 8 are raised to 8.                                                                                                                                                                                                                                                                                                                                                                                                     | Twice the processor count, 8 to 100       |
| `gravitino.server.webserver.maxThreads`                | Maximum threads in the Jetty thread pool. Values below 8 are raised to 8, and the value must be at least `minThreads`.                                                                                                                                                                                                                                                                                                                                                        | Four times the processor count, min 400   |
| `gravitino.server.webserver.threadPoolWorkQueueSize`   | Size of the Jetty thread pool work queue.                                                                                                                                                                                                                                                                                                                                                                                                                                     | `100`                                     |
| `gravitino.server.webserver.idleTimeout`               | Timeout in milliseconds for idle connections.                                                                                                                                                                                                                                                                                                                                                                                                                                 | `30000`                                   |
| `gravitino.server.webserver.stopTimeout`               | Time in milliseconds Jetty waits for a graceful shutdown. See `org.eclipse.jetty.server.Server#setStopTimeout`.                                                                                                                                                                                                                                                                                                                                                               | `30000`                                   |
| `gravitino.server.shutdown.timeout`                    | Time in milliseconds for the Gravitino server itself to shut down gracefully.                                                                                                                                                                                                                                                                                                                                                                                                 | `3000`                                    |
| `gravitino.server.webserver.requestHeaderSize`         | Maximum size in bytes of an HTTP request header.                                                                                                                                                                                                                                                                                                                                                                                                                              | `131072`                                  |
| `gravitino.server.webserver.responseHeaderSize`        | Maximum size in bytes of an HTTP response header.                                                                                                                                                                                                                                                                                                                                                                                                                             | `131072`                                  |
| `gravitino.server.webserver.customFilters`             | Comma-separated list of servlet filter class names to apply to the API.                                                                                                                                                                                                                                                                                                                                                                                                       | (empty)                                   |
| `gravitino.server.webserver.trustedProxies`            | Comma-separated list of IP addresses or CIDR blocks (IPv4 or IPv6) of reverse proxies whose `X-Forwarded-For` header is trusted when recording the client address. Host names are not allowed.                                                                                                                                                                                                                                                                                | (empty)                                   |
| `gravitino.server.webserver.requestHeaderAllowlist`    | Comma-separated literal HTTP header names to capture in logging context and audit events. Sensitive names are rejected; see [Request correlation headers](#request-correlation-headers).                                                                                                                                                                                                                                                                                      | (empty)                                   |
| `gravitino.server.rest.extensionPackages`              | Comma-separated list of packages to scan for additional REST resources.                                                                                                                                                                                                                                                                                                                                                                                                       | (empty)                                   |
| `gravitino.server.visibleConfigs`                      | Comma-separated list of extra properties to expose on the unauthenticated `GET /configs` endpoint, on top of the fixed set it always returns. Additive, so each entry widens what is public.                                                                                                                                                                                                                                                                                  | (empty)                                   |
| `gravitino.server.bulk.maxItems`                       | Maximum number of items allowed in a single bulk request.                                                                                                                                                                                                                                                                                                                                                                                                                     | `100`                                     |
| `gravitino.server.webserver.includeErrorStackTrace`    | Whether HTTP error responses include server-side stack traces. Set this to `false` in new deployments because responses can expose internal implementation details. It remains `true` by default only to avoid breaking legacy clients that expect the `stack` field. See [OWASP REST Security: Error handling](https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html#error-handling) and [CWE-209](https://cwe.mitre.org/data/definitions/209.html). | `true`                                    |

Filters named in `customFilters` must be standard `javax.servlet` filters. Pass parameters to a
filter with properties of the form
`gravitino.server.webserver.{filter_class_name}.param.{param_name} = {value}`.

`trustedProxies` controls the client address recorded in audit events. A caller can set
`X-Forwarded-For` to any value, so the server honors it only when the TCP peer is a trusted proxy.
In that case the server reads every `X-Forwarded-For` header from right to left, skips trusted
proxies, and records the first address that is not one. Entries to the left of that address were
supplied by the client and are ignored. Empty list elements are skipped. If an entry is not an IP address, the server
stops and records the last trusted hop. When `trustedProxies` is empty, the default, `X-Forwarded-For` is
ignored and the TCP peer address is recorded. Recorded addresses are in canonical form, with IPv6
compressed and without brackets, for example `::1`. An entry that is not an IP address or CIDR
block fails server startup. IPv6 link-local addresses (`fe80::/10`) cannot be trusted proxies: the
same link-local address can name different hosts on different network links, so an entry inside
`fe80::/10` also fails startup, and a link-local peer is never trusted even when a wider entry such
as `::/0` covers it. Use a global or unique local address (for example `fd00::/8`) for the proxy.

If Gravitino runs behind a load balancer, ingress controller, or other reverse proxy, list their
addresses here. Otherwise the audit log records the proxy address for every request. List only
the proxies themselves: trusting a range that untrusted clients can connect from, such as a whole
Kubernetes pod CIDR, lets those clients choose the recorded address again.

```properties
gravitino.server.webserver.trustedProxies = 10.0.0.10, 10.0.1.0/24, fd00:10::/64
```

`GET /configs` backs the Web UI, so it answers without authentication and always returns
`gravitino.authenticators`, `gravitino.authorization.enable`, and `gravitino.schema.separator`.
It adds the OAuth client settings when `oauth` is among the authenticators. Treat anything you add
through `visibleConfigs` as public, and only add properties that a client needs before it can
authenticate.

Set `gravitino.server.visibleConfigs` when a Web UI or another client needs extra server
configuration, for example to use the server's session timeout settings rather than local UI
defaults. Set both the property values and the comma-separated list of keys in
`conf/gravitino.conf`, then restart the server:

```properties
gravitino.ui.sessionIdleTimeoutMs = 1800000
gravitino.ui.sessionMaxDurationMs = 28800000
gravitino.server.visibleConfigs = gravitino.ui.sessionIdleTimeoutMs,gravitino.ui.sessionMaxDurationMs
```

Clients can then read those values from `GET http://localhost:8090/configs`. A key with no
explicitly configured value is omitted. Leave the list empty when clients do not need additional
settings; the fixed configuration keys are still returned. This setting controls configuration
visibility, not access to catalogs or other metadata. Never include passwords, tokens, client
secrets, or administrator lists. See [Web UI session settings](webui-v2.md#session-timeout-configuration) for the
UI's configuration lookup order.

Two further groups of `gravitino.server.webserver.*` properties are documented elsewhere, because
they belong to features rather than to the web server itself. TLS, key stores, trust stores, and
client certificate authentication are in [HTTPS](security/how-to-use-https.md). The CORS filter
and its allowed origins, methods, and headers, needed when a browser client runs on a different
origin than the server, are in [CORS](security/how-to-use-cors.md).

#### Schema Names

Catalogs that support hierarchical schemas expose the hierarchy as a single delimited name at
the API boundary. Internally the levels are stored with ASCII-1 as the physical separator, so
the configured separator is an external representation only, and it may be neither blank, nor
`.`, nor ASCII-1.

| Configuration Item           | Description                                                                                                                                                       | Default Value |
|------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.schema.separator` | Separator representing a multi-level schema name at the API boundary, as in `A:B:C`. See [Hierarchical schema](lakehouse-iceberg-catalog.md#hierarchical-schema). | `:`           |

#### Health Check Endpoints

Gravitino exposes three health endpoints following
[MicroProfile Health](https://microprofile.io/project/eclipse/microprofile-health) semantics. All
of them are exempt from authentication, so Kubernetes probes, load balancers, and traffic managers
reach them without credentials.

| Endpoint                | Root Alias          | Description                                                                                                                                         | HTTP Status |
|-------------------------|---------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| `GET /api/health/live`  | `GET /health/live`  | Liveness. Returns 200 if an HTTP thread can respond and no OOM has been observed; otherwise 503. Use it to decide whether to restart a pod.         | 200 or 503  |
| `GET /api/health/ready` | `GET /health/ready` | Readiness. Returns 200 when no OOM has been observed and the entity store answers within the probe timeout; otherwise 503. Use it to route traffic. | 200 or 503  |
| `GET /api/health`       | `GET /health`       | Aggregate. Returns 200 when both of the above pass. Also aliased as `GET /health.html`.                                                             | 200 or 503  |

| Configuration Item                                   | Description                                                         | Default Value |
|------------------------------------------------------|---------------------------------------------------------------------|---------------|
| `gravitino.server.health.entityStore.probeTimeoutMs` | Timeout in milliseconds for the entity store probe behind `/ready`. | `2000`        |

Every endpoint returns the same JSON shape, but not the same checks. `code` is always `0`,
`status` is `up` or `down`, and `checks` carries one entry per component probed. `/live` reports
`httpServer` alone, `/ready` reports `entityStore` alone, and the aggregate endpoint reports both
while no OOM has been observed:

```json
{
  "code": 0,
  "status": "down",
  "checks": [
    { "name": "httpServer", "status": "up", "details": {} },
    { "name": "entityStore", "status": "down", "details": { "reason": "timeout" } }
  ]
}
```

A failing `entityStore` check reports `timeout`, `interrupted`, `probe-rejected`,
`entity store not initialized`, or the simple class name of an unexpected exception.

After an observed `OutOfMemoryError` (including Metaspace OOM), all three endpoints and their root
aliases return 503 with a single `jvm: down` check and the reason `OutOfMemoryError; restart required`.
This state persists until process restart; successful requests do not reset it. See
[Out-of-memory failures](./health-and-readiness.md#out-of-memory-failures) for detection scope.

#### JVM Memory

`GRAVITINO_MEM` sets the heap and metaspace flags. The launch scripts append it to `JAVA_OPTS`, and
the Iceberg REST server and Lance REST server launchers read the same variable. Set it in
`conf/gravitino-env.sh` or in the environment before starting the server.

The default, from `bin/common.sh`, is `-Xms1024m -Xmx1024m -XX:MaxMetaspaceSize=512m`. Raise it in
line with catalog count, plugin count, and query concurrency: `-Xms4g -Xmx4g
-XX:MaxMetaspaceSize=1g` suits a moderate production server, and larger deployments go beyond that.

#### Metrics

| Configuration Item                        | Description                                                                                                                                                                                                                                                                                                                                                                                    | Default Value |
|-------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.metrics.timeSlidingWindowSecs` | Deprecated, no longer used. Duration timers and histograms now use an exponentially-decaying reservoir instead of a fixed time window, so infrequently-invoked operations keep reporting a real duration for far longer (on the order of half a day) instead of reading zero after 60 seconds of inactivity. Operations idle longer than that will still eventually report a duration of zero. | `60`          |

### Storing Metadata

#### Storage Backend

Gravitino stores metadata over JDBC. H2 is the default because it is embedded and needs nothing
external, which makes it right for local development and wrong for anything else: Gravitino makes
no consistency or durability guarantee for metadata held in H2. Production deployments use MySQL or
PostgreSQL, and the setup procedure for both is in
[Relational Backend Storage](how-to-use-relational-backend-storage.md).

The driver, user, and password properties are required whenever the URL is not `jdbc:h2`.

| Configuration Item                                     | Description                                                                                                                                                                                                          | Default Value                 |
|--------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------|
| `gravitino.entity.store`                               | Entity storage implementation. `relational` is the only supported value.                                                                                                                                             | `relational`                  |
| `gravitino.entity.store.relational`                    | Relational storage implementation. `JDBCBackend` is the only supported value, and it covers H2, MySQL, and PostgreSQL.                                                                                               | `JDBCBackend`                 |
| `gravitino.entity.store.relational.jdbcUrl`            | Database URL the backend connects to.                                                                                                                                                                                | `jdbc:h2`                     |
| `gravitino.entity.store.relational.jdbcDriver`         | Driver class name. Place the driver jar in `${GRAVITINO_HOME}/libs/`.                                                                                                                                                | `org.h2.Driver`               |
| `gravitino.entity.store.relational.jdbcUser`           | Database username.                                                                                                                                                                                                   | `gravitino`                   |
| `gravitino.entity.store.relational.jdbcPassword`       | Database password.                                                                                                                                                                                                   | `gravitino`                   |
| `gravitino.entity.store.relational.storagePath`        | Where embedded H2 keeps its files. A relative value resolves against `${GRAVITINO_HOME}`. The default sits inside the deployment directory, so an upgrade that replaces that directory discards the data. Change it. | `${GRAVITINO_HOME}/data/jdbc` |
| `gravitino.entity.store.relational.maxConnections`     | Maximum size of the JDBC connection pool.                                                                                                                                                                            | `100`                         |
| `gravitino.entity.store.relational.maxIdleConnections` | Maximum idle connections retained per server; capped by `maxConnections`. Budget for it on every server, plus any JDBC catalog pools that use the same database instance.                                            | `10`                          |
| `gravitino.entity.store.relational.maxWaitMillis`      | Maximum wait in milliseconds for a connection from the pool.                                                                                                                                                         | `1000`                        |
| `gravitino.entity.store.maxTransactionSkewTimeMs`      | Maximum transaction skew in milliseconds.                                                                                                                                                                            | `2000`                        |
| `gravitino.entity.store.deleteAfterTimeMs`             | How long in milliseconds deleted and superseded rows are kept. Accepts 10 minutes to 30 days.                                                                                                                        | `604800000` (7 days)          |
| `gravitino.entity.store.versionRetentionCount`         | Number of entity versions kept, including the current one. Accepts 1 to 10. Semantic Models use their own setting.                                                                                                                                          | `1`                           |
| `gravitino.entity.store.semanticModel.versionRetentionCount` | Number of newest Semantic Model revisions kept per model. Accepts 1 to 1000. Active and explicitly published revisions are kept independently. | `100` |

#### Caching

The server caches entities in memory to avoid reading the backend on every request. Caching is on
by default, and the properties below tune what it holds and how it evicts.

| Configuration Item               | Description                                                                         | Default Value      |
|----------------------------------|-------------------------------------------------------------------------------------|--------------------|
| `gravitino.cache.enabled`        | Whether to cache entities at all.                                                   | `true`             |
| `gravitino.cache.implementation` | Cache implementation. Use the short name, not a fully qualified class name.         | `caffeine`         |
| `gravitino.cache.maxEntries`     | Maximum number of cached entries. Ignored when `enableWeigher` is `true`.           | `10000`            |
| `gravitino.cache.expireTimeInMs` | Time to live in milliseconds, measured from entry creation.                         | `3600000` (1 hour) |
| `gravitino.cache.enableWeigher`  | Whether to evict by weight rather than by entry count.                              | `true`             |
| `gravitino.cache.enableStats`    | Whether to log hit count, miss count, and load failures every five minutes at INFO. | `false`            |
| `gravitino.cache.lockSegments`   | Number of lock segments used to reduce contention.                                  | `16`               |

##### Shared cache with Redis

By default each server keeps its own Caffeine cache, so a write on one server does not clear the
copies held by the others until the change log reaches them. Setting
`gravitino.cache.implementation` to `redis` keeps one copy of every cached entity in Redis instead,
shared by every server: a write on any server clears the shared copy once, and every other server
observes the change immediately. Reads then cost a network round trip, so keep the default on a
single server.

The Redis cache is a shared cache, not a strongly consistent pair with the metadata database. The
cache is only touched after the database has committed, and an invalidation never updates an entry
in place, so most Redis failures degrade to a cache miss. Other servers can still be served the
previous copy of an entity in these cases:

- The invalidation after a commit does not reach Redis (Redis down, timed out, or the client lacks
  permission). It is retried once; if that fails too, the write still succeeds, the server logs an
  error naming the entity, and the `redis-entity-cache` metric `invalidation-failures-total` is
  incremented.
- A server dies between its database commit and the invalidation that follows it.
- A Redis failover with asynchronous replication loses an invalidation Redis had acknowledged.

Every server replays the entity change log for a Redis cache too, repeating each recorded
invalidation, so in each case the previous copy is served for at most about
`gravitino.entityChangeLog.pollIntervalSecs`, and never longer than
`gravitino.cache.expireTimeInMs`. Operations that cannot tolerate that must read the database
directly.

Redis must run with `maxmemory-policy` set to `noeviction` or one of the `volatile-*` policies. The
cache keeps its invalidation fences in keys without a TTL, which those policies never evict; under
an `allkeys-*` policy Redis could evict a fence and let a stale entry back in, so a server refuses
to start when Redis reports one. When `CONFIG GET` is not permitted, as on some managed offerings,
the server logs a warning instead and the operator must check the policy.

| Configuration Item                  | Description                                                                                                                                                                                     | Default Value                          |
|-------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------|
| `gravitino.cache.redis.address`     | Comma-separated `host:port` list. Required when the implementation is `redis`. A standalone Redis takes exactly one address; a Redis Cluster takes one or more seed nodes and `cluster = true`. | (none)                                 |
| `gravitino.cache.redis.cluster`     | Whether the address points at a Redis Cluster.                                                                                                                                                  | `false`                                |
| `gravitino.cache.redis.namespace`   | Prefix of every key the cache writes, so several Gravitino clusters can share one Redis. Letters, digits and `.`, `_`, `-`, `:` only; a namespace never matches keys of a longer namespace it prefixes. | `gravitino`                            |
| `gravitino.cache.redis.ssl`         | Whether to connect over TLS. The JVM's default trust store verifies the server certificate.                                                                                                     | `false`                                |
| `gravitino.cache.redis.serializer`  | Serialization format for cached entities. Only `kryo` is supported.                                                                                                                             | `kryo`                                 |
| `gravitino.cache.redis.timeoutMs`   | Connection and command timeout in milliseconds. A read or write that exceeds it is treated as a miss.                                                                                           | `1000`                                 |
| `gravitino.cache.redis.username`    | Optional Redis ACL user name.                                                                                                                                                                   | (none)                                 |
| `gravitino.cache.redis.password`    | Optional Redis password.                                                                                                                                                                        | (none)                                 |

`gravitino.cache.expireTimeInMs` is the value TTL for Redis as well and must be positive;
`maxEntries` and `enableWeigher` apply only to the Caffeine cache, since Redis is sized by the
operator. All keys of one metalake share a Redis Cluster hash slot, so a metalake's entries live on
one cluster node. A server that cannot reach Redis at startup fails to start rather than running
uncached. Anyone who can write to the Redis can write the bytes servers deserialize, so protect it
with an ACL user and password, enable `ssl` on untrusted networks, and do not share it with
unrelated tenants; servers only deserialize Gravitino entity classes and a fixed set of JDK and
Guava value types.

Each cached entry records the invalidation generations of its own identifier and of every
container above it, and is served only while they are unchanged. Invalidating a container therefore
takes constant time however much is cached below it: entries below stop being served at once and
are removed by their next read or by their TTL. A cache fill is only performed when a read miss on
the same thread bounded the load that produced it, so a load that began before an invalidation
can never refill the key afterwards. A fill with no such bound, such as caching a freshly inserted
entity, is skipped and the next read loads the entity instead; if an earlier miss of the same key
on the same thread left a bound behind, the fill is checked against that bound, which is equally
safe. Stopping a server releases only its own Redis client and leaves the shared entries for the
other servers; clearing the shared cache is a separate maintenance operation that scans the
keyspace.

Each server registers `redis-entity-cache` metrics: `hits-total`, `misses-total`,
`stale-reads-total`, `fills-written-total`, `fills-rejected-total`, `fills-skipped-total`,
`redis-failures-total` and `invalidation-failures-total`. A cache whose fills are all rejected or
skipped, or whose commands fail, is visible there.

Two eviction limits apply at once. Time to live always applies: an entry older than
`expireTimeInMs` expires and is cleaned up asynchronously. The clock starts when the entry is
written and is not reset by reads, so in a multi-node deployment `expireTimeInMs` is also the upper
bound on how long a node can serve a stale entry if a cross-node invalidation is ever missed (see
[Change Log Propagation](#change-log-propagation)). Alongside it, the cache bounds its size
either by count or by weight. With `enableWeigher` disabled, Caffeine's W-TinyLFU policy evicts the
least-used entries once `maxEntries` is reached. With `enableWeigher` enabled, each entity type
carries a weight, larger for entities higher in the hierarchy, and eviction targets a total weight
budget instead; `maxEntries` is ignored, and a single entry heavier than the whole budget is never
cached.

#### Change Log Propagation

Caches are local to each server, so a metalake modified on one server would otherwise stay stale on
its neighbors. Every server writes its changes to an entity change log table and polls that table
to invalidate what other servers have touched. A separate cleaner trims old rows.

Each poll reads at most `pollBatchSize` incremental records and, when a replay sweep is in
progress or due, one additional recent-history page of at most `pollBatchSize` records. If either query returns a
full page, the next poll starts immediately instead of waiting `pollIntervalSecs`, so a backlog is drained as fast as the
server can read and apply batches rather than at a fixed `pollBatchSize / pollIntervalSecs`
records per second. Once both queries return fewer records than the batch size, or the cycle
fails, the server waits `pollIntervalSecs` again. A change written on one server therefore normally becomes visible
on the others within about `pollIntervalSecs`, plus the time needed to drain any backlog ahead of
it. Continuous draining deliberately has no minimum delay between batches; a sustained backlog
can therefore keep the data query running at the rate the database and listeners support. The
observability-only database-tail query is sampled at most once per `pollIntervalSecs` during a
full incremental-batch drain; partial and empty incremental queries still sample the tail,
including each cycle of a replay-only drain. Each poll holds its whole batch
in memory, so raise `pollBatchSize` in moderate steps.

| Configuration Item                              | Description                                                                                                                                                                                   | Default Value       |
|-------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------|
| `gravitino.entityChangeLog.pollIntervalSecs`    | Interval in seconds between polls once a server has caught up. Must be positive.                                                                                                              | `3`                 |
| `gravitino.entityChangeLog.pollBatchSize`       | Maximum number of change log records read per poll. A full batch is followed by another poll right away. Must be positive.                                                                    | `2000`              |
| `gravitino.entityChangeLog.replayWindowSecs`    | Recent-history recorded-age window in seconds, using database time. Replay sweeps start at most once per `max(pollIntervalSecs, replayWindowSecs / 4)`. `0` disables replay; maximum `86400`. | `60`                |
| `gravitino.entityChangeLog.replayMaxEntries`    | Maximum event IDs remembered locally for deduplication. Must be positive. Capacity eviction permits duplicate invalidations.                                                                  | `100000`            |
| `gravitino.entityChangeLog.retentionSecs`       | How long in seconds change log rows are kept, measured by database time. `0` disables cleanup; otherwise use at least ten times `pollIntervalSecs`.                                           | `2592000` (30 days) |
| `gravitino.entityChangeLog.cleanupIntervalSecs` | Interval in seconds between cleaner runs. Must be positive.                                                                                                                                   | `86400` (1 day)     |

The built-in entity, catalog, and authorization listeners opt into replay. Third-party
`EntityChangeLogListener` implementations keep incremental-only delivery by default. Override
`supportsReplay()` to return `true` only when callbacks tolerate duplicate event IDs.

All valid catalog events invalidate their cache entry, including locally originated events.
Name-based local mutation markers are not used because polling can race marker registration and
replay can repeat rows. This may add a local catalog reload; existing operation leases defer
connection-pool/classloader cleanup until in-flight operations finish. Point reads and insert
publications also check the entity-cache invalidation epoch so an ancestor invalidation cannot
leave an old value cached after a concurrent load. An overlapping read can still return its
original snapshot; this does not introduce linearizable reads.

Auto-increment ID allocation order is not commit order. A transaction can commit a lower ID after
another row has advanced the incremental cursor. Recent-history replay scans at or behind that
cursor, ordered by `(created_at, id)` with a fixed ID ceiling per sweep. Each query uses the database
clock, and the existing `created_at` index supports the time filter; repeated IDs are suppressed
by a process-local bounded set.
Full replay pages continue immediately, but every cycle delivers its incremental batch first.
A new sweep starts at most once per `max(pollIntervalSecs, replayWindowSecs / 4)`, 15 seconds by
default; the first sweep after startup runs at once. A row that becomes visible behind an already
scanned replay page, or between sweeps, is considered on the next sweep. Late-commit recovery can
therefore take up to one extra sweep interval, and a row is guaranteed to be replayed only if it
becomes visible before its recorded age exceeds the window minus one sweep interval (45 seconds by
default).

The window measures age of the stored **`created_at`**, not time since commit. PostgreSQL's
existing writer uses `CURRENT_TIMESTAMP`, which is the transaction start timestamp; a long
transaction can therefore consume replay headroom even before inserting its log row. Transactions
that commit outside it, records deleted by retention cleanup, and an overloaded replay sweep can still lose
invalidations. Keep retention longer than the replay window and allow enough headroom for polling
and backlog. This is bounded compensation, not a lossless delivery protocol. Replay does not change
cache TTLs. Each sweep rereads every row in the window; deduplication avoids repeated listener work,
not the SQL reads. With the sweep interval at a quarter of the window, each row is read by about
four sweeps per server, so replay reads grow with write rate and server count but not with the
poll interval. More recent rows than
`replayMaxEntries` can cause repeated invalidations, including catalog reloads; increase capacity or reduce the window based on measured traffic and memory.

At startup, INFO logs report the window and dedup capacity. A WARN containing
`Entity change log replay found` reports previously unseen rows behind the cursor, with cursor,
startup cursor, window, approximate oldest recorded age, and up to 20 event summaries
(`id:type:operation:name`). DEBUG logs include every replayed row's timestamp and age, and page/sweep
progress. This is evidence of a **possible** late commit: dedup eviction can also produce unseen
IDs. The first sweep after startup replays recent history into an empty dedup set, so it logs
`Entity change log startup replay delivered` at INFO instead. Ages compare JVM and database clocks and are not commit latency.
`replay failed` logs include page cursors and the exception; incremental delivery is preserved,
and replay retries are limited to one attempt per polling interval during a failure.
`replay dedup capacity reached` reports accumulated eviction and possible repeated invalidations,
at most once per polling interval. The `entity-change-log` metrics `replay-records-total`,
`replay-failures-total`, and `dedup-evictions-total` count the same events for monitoring. An event never observed because it committed outside the window
cannot be diagnosed from replay logs alone.
The `record-lag` gauge compares maximum ID and cursor, so a value of zero does not rule out a
late lower-ID commit; inspect the replay diagnostics as well.

#### Tree Lock

Gravitino serializes some conflicting metadata operations with an in-memory tree lock. It is the
only lock implementation available, and it is per-server. Partition, tag, policy, owner, model and
table-level statistic operations do not take it. Partition operations delegate consistency to the
catalog implementation; the other operations rely on the entity store's transaction and concurrency
controls. Conflicting writes may return HTTP 409, while an idempotent delete may return `false` if
another delete or rename wins. Partition statistics still take the tree lock, because a partition
statistic storage need not update atomically.

| Configuration Item                   | Description                                          | Default Value |
|--------------------------------------|------------------------------------------------------|---------------|
| `gravitino.lock.maxNodes`            | Maximum tree lock nodes held in memory.              | `100000`      |
| `gravitino.lock.minNodes`            | Minimum tree lock nodes held in memory.              | `1000`        |
| `gravitino.lock.cleanIntervalInSecs` | Interval in seconds for reclaiming stale lock nodes. | `60`          |

### Loading Catalogs

These properties govern how the server loads and isolates catalogs. The properties that configure
an individual catalog are covered under [Catalog Properties](#catalog-properties).

`credential.backfillToProperties` below is the escape hatch for connectors that cannot consume
vended credentials; the mechanism it opts out of is described in
[Credential Vending](security/credential-vending.md).

| Configuration Item                                  | Description                                                                                                                                                                                                                                                                                            | Default Value |
|-----------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.catalog.cache.evictionIntervalMs`        | Interval in milliseconds before an idle catalog is evicted from the catalog cache.                                                                                                                                                                                                                     | `3600000`     |
| `gravitino.catalog.classloader.isolated`            | Whether to load each catalog's libraries and configuration in an isolated classloader rather than the application classloader.                                                                                                                                                                         | `true`        |
| `gravitino.catalog.classloader.sharing.enabled`     | Whether catalogs whose isolation-relevant properties match may share one classloader. Sharing reduces Metaspace usage; disabling it gives every catalog its own.                                                                                                                                       | `true`        |
| `gravitino.catalog.credential.backfillToProperties` | Whether to return hidden catalog credentials such as `jdbc-password` in the catalog properties response, for connectors that cannot consume vended credentials. Anyone who can read catalog properties can then read those credentials. Turn it off once your connectors are upgraded.                 | `false`       |

### Sensitive property key matching

Gravitino masks credential-like property keys on list/get responses and can recover undeclared
inline values via `getSecrets`. By default, a key matches when its name contains `secret`,
`password`, `token`, `credential`, `access`, or `account` (case-insensitive).

`gravitino.secret.sensitiveKeyKeywords` **replaces** that default list. It does not store
values in the secret manager. Provider registration, bindings, references, and the secrets API
are in [Secret Manager](security/secret-manager.md). Use it to drop a default
keyword that masks unrelated properties (for example omit `access` and `account`), to add a typo
or extra word (for example `passwrod` or `private`), or set it to empty to disable name-based
matching. The value is a comma-separated list. Each entry is a case-insensitive literal substring
of the property key, not a regular expression. Keep entries specific; overly broad values such as
`key` can mask unrelated properties.

| Configuration Item                      | Description                                                                                                                                                                                      | Default Value                                     |
|-----------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------------|
| `gravitino.secret.sensitiveKeyKeywords` | Comma-separated keywords for credential-like property keys. Replaces the default list. Each entry is a literal substring, not a regular expression. An empty value disables name-based matching. | `secret,password,token,credential,access,account` |

### Securing the Server

#### Authentication

Authentication decides who a caller is. It is off by default: an unconfigured server trusts
whatever username the client sends.

| Configuration Item         | Description                                                                                                    | Default Value |
|----------------------------|----------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.authenticators` | Comma-separated authenticators to enable. Valid values are `simple`, `oauth`, `kerberos`, `basic`, and `none`. | `simple`      |

Naming an authenticator is one line; configuring it is not. Each value reads its own family of
`gravitino.authenticator.*` properties, covered in
[How to Authenticate](security/how-to-authenticate.md). To hold users, password hashes, and group
membership in Gravitino's own relational store rather than an external provider, see
[Local users and groups](security/local-users-and-groups.md).

`gravitino.authenticator`, in the singular, is a deprecated spelling that still works.

#### Authorization

Authorization decides what an authenticated caller may do. It is also off by default, and turning
it on requires naming the service admins, since that property has no default of its own.

| Configuration Item                                      | Description                                                                                                                                 | Default Value                                                         |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `gravitino.authorization.enable`                        | Whether to enforce privileges on metadata operations.                                                                                       | `false`                                                               |
| `gravitino.authorization.serviceAdmins`                 | Comma-separated users who administer the service. Metalake creation is restricted to them.                                                  | (none)                                                                |
| `gravitino.authorization.impl`                          | Authorizer implementation.                                                                                                                  | `org.apache.gravitino.server.authorization.jcasbin.JcasbinAuthorizer` |
| `gravitino.authorization.tagBasedAuthorization.enabled` | Enable [tag-based access control](./policies.md#tag-based-access-control) in the built-in authorizer. Requires authorization to be enabled. | `false`                                                               |
| `gravitino.authorization.threadPoolSize`                | Threads serving authorization checks.                                                                                                       | `100`                                                                 |

The privilege model these properties switch on, roles, grants, ownership, and the
`gravitino.authorization.jcasbin.*` tuning of the default authorizer, is described in
[Access Control](security/access-control.md). To push enforcement down into the underlying systems
through Apache Ranger or a native permission model, see
[Authorization Pushdown](security/authorization-pushdown.md).

#### Remote File Fetching

The server fetches files by URI in two situations: staging a job's files, and loading catalog files
such as a Kerberos keytab. Both accept remote URIs, so both are a path by which a caller who can
create a catalog or submit a job could make the server issue requests of its own.

| Configuration Item                         | Description                                                                                                   | Default Value |
|--------------------------------------------|---------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.fetchFile.blockUnsafeRemoteUri` | Whether to refuse remote URIs that resolve to unsafe addresses. Disable only for trusted URIs that need them. | `true`        |

#### Audit Logging

The audit log framework has two halves. A formatter turns an `Event` into an `AuditLog`, and a
writer puts that `AuditLog` somewhere. Both are interfaces, so a deployment with its own log
pipeline can replace either.

| Configuration Item                    | Description                    | Default Value                                     |
|---------------------------------------|--------------------------------|---------------------------------------------------|
| `gravitino.audit.enabled`             | Whether to write an audit log. | `false`                                           |
| `gravitino.audit.formatter.className` | Formatter class name.          | `org.apache.gravitino.audit.v2.SimpleFormatterV2` |
| `gravitino.audit.writer.className`    | Writer class name.             | `org.apache.gravitino.audit.FileAuditWriter`      |

`SimpleFormatterV2` is the default formatter. `JsonAuditFormatter` is available where structured
output is wanted: it emits one JSON object per line, serializes `customInfo`, and writes timestamps
as ISO 8601 with millisecond precision and a zone offset.

`customInfo` always includes the request's query parameters, captured automatically for every
event — not just the ones an operation dispatcher explicitly reports. For example, a listing
endpoint's `?details=true` shows up in the audit entry for that request even though no dispatcher
code added it. Both formatters redact a `customInfo` value, replacing it with `***`, when its key
either exactly matches `authorization`, `cookie`, `x-amz-security-token`, `s3.access-key-id`, or
`jdbc-password`, or contains (case-insensitively) `password`, `secret`, `token`, `credential`,
`apikey`, `accesskey`, `privatekey`, `auth`, or `signature` — so a caller-named parameter like
`?token=...` or `?myApiKey=...` is masked even though its exact name was never enumerated. A short,
fixed list of keys the server itself always uses (e.g. `http.method`, `http.status`, `auth.method`)
is exempt from that substring check, since otherwise `auth.method` would be masked for merely
containing "auth".

#### Request correlation headers

To correlate server requests with an external scheduler, explicitly allowlist the header names:

```properties
gravitino.server.webserver.requestHeaderAllowlist = X-Job-Id,X-Execution-Id
```

The default is empty (capture disabled). Names are case-insensitive and normalized to lowercase.
Only the first value of each present allowlisted header is captured; absent headers are omitted.
The allowlist supports at most 32 distinct literal names, each at most 128 characters. Invalid
names, `Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie`, `WWW-Authenticate`,
`Proxy-Authenticate`, and names matched by the audit formatter's sensitive-key rules are rejected
at startup, even when explicitly configured. Do not allowlist other headers that carry credentials
or personal data.

Values are limited to 256 UTF-16 code units plus `...(truncated)` when truncated, without splitting
surrogate pairs. Control characters, Unicode format characters (including bidi controls), and
unpaired surrogates are replaced with spaces. Captured values appear in audit `customInfo` as
`request.header.x-job-id` and `request.header.x-execution-id`, including operation failures and
HTTP failures such as authentication rejection. Auditing must be enabled to write audit events.
The existing audit formatter redaction rules also apply to these fields. Events retain a snapshot
for asynchronous listeners; no listener needs to read the request thread's context.

The same keys are available in SLF4J MDC during request processing even when auditing is disabled.
To include them in server logs, add explicit MDC fields to the applicable Log4j2 layout in
`conf/log4j2.properties`, for example:

```properties
appender.rolling.layout.pattern = %d{yyyy-MM-dd HH:mm:ss.SSS} %level [%t] job=%X{request.header.x-job-id} execution=%X{request.header.x-execution-id} - %msg%n
```

MDC enriches log entries that are already emitted; changing the layout does not create a log entry
for every request. In particular, `AuthenticationFilter` does not log normal 401/403 rejections.
Those requests are recorded through HTTP fallback audit events when auditing is enabled.

Request MDC keys are restored and captured headers are cleared when processing exits, including
when an exception escapes. MDC is scoped to the request thread; it is not automatically propagated
to arbitrary background tasks. Header values are caller-supplied correlation hints, not verified
identities and must not be used for authorization. The `request.header.` audit namespace is
reserved; query parameters with that prefix are excluded so they cannot impersonate captured
headers. Jetty-level rejections that occur before the servlet filter chain cannot be captured.
The setting applies to the main server and, with their respective service prefixes, the Iceberg
and Lance REST servers.

#### HTTP audit coverage

Every request that reaches the server produces at least one audit entry, even one whose operation
has no dedicated `Event` subclass: `HttpAuditFilter` dispatches a generic fallback event (method,
URI, status code, and the same auto-captured query parameters) for any request where no
operation-layer event fired. On a server that sees a high rate of otherwise-unaudited calls to the
same endpoint — for example an Iceberg REST catalog's `/v1/config`, which some clients poll
frequently — this can measurably increase audit log volume; size log rotation and retention in
`conf/log4j2.properties` (below) accordingly.

`FileAuditWriter` is the default writer, and it manages no files itself. Rotation, compression, and
retention are delegated to Log4j2 through a logger named `gravitino.audit`, configured by the
`audit_file` appender group in `conf/log4j2.properties`. Out of the box it writes
`gravitino_audit.log` under the log directory and rotates it daily and at 256 MB into numbered gzip
archives. It deletes archives older than 30 days and, oldest first, archives beyond 10 GB in total.
Change the retention or the path there:

```properties
# conf/log4j2.properties
property.auditLogMaxTotalSize = 30GB
appender.audit_file.strategy.delete.ifFileName.ifAny.ifLastModified.age = 90d

appender.audit_file.fileName    = /var/log/gravitino/my_audit.log
appender.audit_file.filePattern = /var/log/gravitino/my_audit_%d{yyyyMMdd}.%i.log.gz
# Deletion must look in the new directory and match the new archive names.
appender.audit_file.strategy.delete.basePath = /var/log/gravitino
appender.audit_file.strategy.delete.ifFileName.glob = my_audit_*.log.gz
```

Earlier releases set the audit retention with
`appender.audit_file.strategy.delete.ifAll.ifLastModified.age`. That key no longer exists. Log4j2
rejects a configuration file that still sets it, and the server then writes no log files. See
[Log rotation and retention](./how-to-install.md#log-rotation-and-retention) for all logs.

Earlier releases configured the writer directly through `gravitino.audit.writer.file.*`. Those
properties now do nothing, and `FileAuditWriter` logs a warning at startup if it finds any of them.

| Removed Property                                | Configure Instead In `conf/log4j2.properties`                     |
|-------------------------------------------------|-------------------------------------------------------------------|
| `gravitino.audit.writer.file.fileName`          | `appender.audit_file.fileName`                                    |
| `gravitino.audit.writer.file.append`            | `appender.audit_file.append`                                      |
| `gravitino.audit.writer.file.flushIntervalSecs` | `immediateFlush` on the appender, or wrap it in an async appender |

### Extending the Server

#### Event Listeners

An event listener receives the events Gravitino emits around metadata operations, which is how
external systems observe the catalog without polling it. To use one, implement
`EventListenerPlugin`, put the jar on the server classpath, and name it in `gravitino.conf`.

| Configuration Item                     | Description                                                                            | Default Value |
|----------------------------------------|----------------------------------------------------------------------------------------|---------------|
| `gravitino.eventListener.names`        | Comma-separated listener names, as in `audit,sync`.                                    | (empty)       |
| `gravitino.eventListener.{name}.class` | Class name of the listener registered under `{name}`.                                  | (none)        |
| `gravitino.eventListener.{name}.{key}` | Any other property under a listener's name is passed through to that plugin unchanged. | (none)        |

Every name in `names` needs a matching `{name}.class`, or the server fails to build that listener.

Each operation emits up to three events: a pre-event before it runs, a post-event after it
succeeds, and a failure event after it throws. The names follow the operation, so `createTable`
produces `CreateTablePreEvent`, `CreateTableEvent`, and `CreateTableFailureEvent`. Operations
served by the Gravitino IRC endpoint carry an `Iceberg` prefix, as in `IcebergCreateTableEvent`.
Not every operation defines all three. Core metadata events live in the
[`org.apache.gravitino.listener.api.event`](https://github.com/apache/gravitino/tree/main/core/src/main/java/org/apache/gravitino/listener/api/event)
package. Built-in IdP (`idp-basic`) user and group mutations additionally emit events from
`org.apache.gravitino.idp.listener.event`, with object identifiers `basic.user.<name>` /
`basic.group.<name>`; see [Local Users and Groups](./security/local-users-and-groups.md#audit-and-events).

Throwing a `ForbiddenException` from a pre-event handler stops the operation before it runs, which
makes pre-events a veto point rather than a notification.

`customInfo()` on every event includes the request's query parameters, and a custom listener
receives them **unredacted** — the masking described under "Audit Logging" above is applied only by
the two built-in audit-log formatters at format time, not to the event object itself. A listener
that forwards `customInfo()` elsewhere (logs, a metrics pipeline, a downstream service) is
responsible for its own redaction if that matters for its destination.

A plugin declares how its events are dispatched:

| Mode             | Behavior                                                                                                                         |
|------------------|----------------------------------------------------------------------------------------------------------------------------------|
| `SYNC`           | Processed inline, before the operation's result reaches the client. A slow listener slows the request.                           |
| `ASYNC_SHARED`   | Processed on a queue and dispatcher shared with other listeners. One slow listener degrades the rest, and events can be dropped. |
| `ASYNC_ISOLATED` | Processed on a queue and dispatcher of its own. Better isolation, at the cost of a queue and thread per listener.                |

#### Auxiliary Services

An auxiliary service runs inside the Gravitino server process on its own port. The property has
no default, but the `gravitino.conf` shipped in the distribution sets it to
`iceberg-rest,lance-rest`, so both start unless you change the line.

| Configuration Item           | Description                                                                                                                  | Default Value |
|------------------------------|------------------------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.auxService.names` | Comma-separated auxiliary services to start. `iceberg-rest` is the Gravitino IRC server, `lance-rest` the Lance REST server. | (empty)       |

The rest of the IRC configuration, and the `gravitino.lance-rest.*` properties of the Lance REST
server, are documented with those services. See
[Iceberg REST Catalog Service](iceberg-rest-service.md).

#### Jobs

| Configuration Item                     | Description                                                                                                                                                    | Default Value                 |
|----------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------|
| `gravitino.job.executor`               | Executor that runs jobs: the built-in `local` or `k8s`, or the name of a custom executor whose class is set by `gravitino.jobExecutor.<name>.class`.            | `local`                       |
| `gravitino.job.stagingDir`             | Directory holding staging files for running jobs. With multiple servers, put it on storage shared by all servers so that any server can return a job's output. | `/tmp/gravitino/jobs/staging` |
| `gravitino.job.stagingDirKeepTimeInMs` | How long in milliseconds a finished job's staging files are kept. Use at least 10 minutes outside testing.                                                     | `604800000` (7 days)          |
| `gravitino.job.statusPullIntervalInMs` | Interval in milliseconds between job status polls. Use at least 1 minute outside testing.                                                                      | `300000` (5 minutes)          |
| `gravitino.job.outputMaxLines`         | Maximum number of lines returned when fetching a job's stdout/stderr output.                                                                                   | `1000`                        |
| `gravitino.job.outputMaxBytes`         | Maximum number of bytes returned from the tail of a job's stdout/stderr when fetching its output.                                                              | `262144` (256KB)              |

#### Table maintenance cooldowns

For `commitTrigger=true` policies that omit `minIntervalMs`, the server uses these
per-type keys, then the code defaults below. Policy content always wins when set. Scheduled
(`timeTrigger`) runs do not apply this cooldown. Orphan cleanup is timeTrigger-only and has no
cooldown config.

| Configuration Item                                     | Description                                              | Default Value  |
|--------------------------------------------------------|----------------------------------------------------------|----------------|
| `gravitino.maintenance.compaction.minIntervalMs`       | Cooldown between finished compaction runs when `commitTrigger=true` | `3600000` (1h) |
| `gravitino.maintenance.manifest-rewrite.minIntervalMs` | Cooldown between finished manifest-rewrite runs when `commitTrigger=true` | `3600000` (1h) |
| `gravitino.maintenance.snapshot-expiry.minIntervalMs`  | Cooldown between finished snapshot-expiry runs when `commitTrigger=true` | `3600000` (1h) |

### Key Management

The server talks to KMS instances you name in `gravitino.conf`. Each name is one configured
instance. To add one, implement `KmsClientFactory` with a public no-arg constructor, put the jar on
the server classpath, and set `gravitino.kms.provider.<name>.className` to that class.
`create(provider, properties)` builds the `KmsClient` for that name. Gravitino does not ship AWS or
Azure factories. Two names may share one class, which is how you run more than one vault of the
same kind.

The list is empty by default, and then the server has no KMS clients. Naming a provider without a
`className`, or with a class the server cannot construct as a `KmsClientFactory`, fails startup.
Client construction validates local configuration only; the first call to the provider is a later
key inspection, not startup.

| Configuration Item                         | Description                                                                                                                                                          | Default Value |
|--------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `gravitino.kms.providers`                  | Comma-separated KMS instance names, with no spaces after commas. Each name must match `[A-Za-z0-9][A-Za-z0-9_-]*` and cannot contain `.`. Duplicates fail startup. | (empty)       |
| `gravitino.kms.provider.<name>.className`  | Required factory class name for that instance. The class must have a no-arg constructor and implement `KmsClientFactory`.                                          | (none)        |
| `gravitino.kms.provider.<name>.<key>`      | Any other property under that name is passed to that factory. Nested dots in `<key>` are allowed, as in `endpoint.region`.                                           | (none)        |

Every name in `providers` needs a matching `.className`. A `gravitino.kms.provider.<name>.*` key
for a name that is not in the list, or any other `gravitino.kms.*` key, fails startup.

Callers name the instance and the key. They do not send `className`. The server already constructed
the factory for `aws-prod` at startup.

```text
# conf/gravitino.conf
gravitino.kms.providers = aws-prod,aws-dr,azure-eu

gravitino.kms.provider.aws-prod.className = com.example.kms.AwsCustomKmsClientFactory
gravitino.kms.provider.aws-dr.className = com.example.kms.AwsCustomKmsClientFactory
gravitino.kms.provider.azure-eu.className = com.example.kms.AzureCustomKmsClientFactory
```

That configuration builds three clients: two instances of one custom AWS factory and one custom
Azure factory. Further `gravitino.kms.provider.<name>.*` keys are factory properties, not a closed
schema; each factory documents the keys it accepts.

## Catalog Properties

Catalog properties configure one catalog rather than the server. They come from two places: a
catalog configuration file supplies defaults for every catalog of that provider, and the
`properties` field on a create-catalog request supplies values for that catalog alone. The request
wins. Neither affects schema or table properties.

A catalog property is one of three kinds. Gravitino defines some itself, as the settings a catalog
needs to work. Gravitino forwards `gravitino.bypass.` properties to the underlying system unless
the catalog rejects them. Anything else Gravitino simply stores for you to use as you like. For
example, the Kafka catalog rejects the Kafka config provider properties, see
[Kafka catalog properties](kafka-catalog.md#catalog-properties).

Passing credentials, tokens, or access keys through `gravitino.bypass.` exposes them: bypassed
properties are not managed by Gravitino and can come back in plaintext from the REST API. Where an
underlying system leaves no alternative, restrict access to the catalog APIs accordingly.

These properties apply to every catalog:

| Configuration Item  | Description                                                                                                                                            | Default Value |
|---------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `package`           | Path to the catalog package, from which Gravitino loads the catalog's libraries and configuration. It holds a `conf` directory and a `libs` directory. | (none)        |
| `cloud.name`        | Cloud the catalog runs on. One of `aws`, `azure`, `gcp`, `on_premise`, or `other`.                                                                     | (none)        |
| `cloud.region-code` | Region code within that cloud.                                                                                                                         | (none)        |

Everything else is per provider. The server adds each configuration directory below to the
classpath automatically, which is also where provider-specific files such as `hdfs-site.xml` go.

| Catalog Provider    | Catalog Properties                                                                      | Configuration File Path                                  |
|---------------------|-----------------------------------------------------------------------------------------|----------------------------------------------------------|
| `hive`              | [Hive catalog properties](apache-hive-catalog.md#catalog-properties)                    | `catalogs/hive/conf/hive.conf`                           |
| `glue`              | [AWS Glue catalog properties](aws-glue-catalog.md#catalog-properties)                   | `catalogs/glue/conf/glue.conf`                           |
| `lakehouse-iceberg` | [Lakehouse Iceberg catalog properties](lakehouse-iceberg-catalog.md#catalog-properties) | `catalogs/lakehouse-iceberg/conf/lakehouse-iceberg.conf` |
| `lakehouse-paimon`  | [Lakehouse Paimon catalog properties](lakehouse-paimon-catalog.md#catalog-properties)   | `catalogs/lakehouse-paimon/conf/lakehouse-paimon.conf`   |
| `lakehouse-hudi`    | [Lakehouse Hudi catalog properties](lakehouse-hudi-catalog.md#catalog-properties)       | `catalogs/lakehouse-hudi/conf/lakehouse-hudi.conf`       |
| `lakehouse-generic` | [Lakehouse Generic catalog properties](lakehouse-generic-catalog.md#catalog-properties) | `catalogs/lakehouse-generic/conf/lakehouse-generic.conf` |
| `jdbc-mysql`        | [MySQL catalog properties](jdbc-mysql-catalog.md#catalog-properties)                    | `catalogs/jdbc-mysql/conf/jdbc-mysql.conf`               |
| `jdbc-postgresql`   | [PostgreSQL catalog properties](jdbc-postgresql-catalog.md#catalog-properties)          | `catalogs/jdbc-postgresql/conf/jdbc-postgresql.conf`     |
| `jdbc-doris`        | [Doris catalog properties](jdbc-doris-catalog.md#catalog-properties)                    | `catalogs/jdbc-doris/conf/jdbc-doris.conf`               |
| `jdbc-starrocks`    | [StarRocks catalog properties](jdbc-starrocks-catalog.md#catalog-properties)            | `catalogs/jdbc-starrocks/conf/jdbc-starrocks.conf`       |
| `jdbc-clickhouse` ‡ | [ClickHouse catalog properties](jdbc-clickhouse-catalog.md#catalog-properties)          | `catalogs/jdbc-clickhouse/conf/jdbc-clickhouse.conf`     |
| `jdbc-hologres` ‡   | [Hologres catalog properties](jdbc-hologres-catalog.md#catalog-properties)              | `catalogs/jdbc-hologres/conf/jdbc-hologres.conf`         |
| `jdbc-oceanbase` ‡  | [OceanBase catalog properties](jdbc-oceanbase-catalog.md#catalog-properties)            | `catalogs/jdbc-oceanbase/conf/jdbc-oceanbase.conf`       |
| `kafka`             | [Kafka catalog properties](kafka-catalog.md#catalog-properties)                         | `catalogs/kafka/conf/kafka.conf`                         |
| `fileset`           | [Fileset catalog properties](fileset-catalog.md#catalog-properties)                     | `catalogs/fileset/conf/fileset.conf`                     |
| `model`             | [Model catalog properties](model-catalog.md#catalog-properties)                         | `catalogs/model/conf/model.conf`                         |

‡ Contributed catalogs, shipped only in the `-all` distribution package. The standard package
does not contain their directories.

## Container Configuration

```shell
docker run --rm -d -p 8090:8090 apache/gravitino:{tag}
```

### How the Container Builds Its Configuration

The container entrypoint rewrites `conf/gravitino.conf` before the JVM starts. It works in two
passes. First it writes its own defaults, unconditionally, over every property it knows a default
for, discarding whatever the file said. Then it applies each supported environment variable that is
set. The result is written back over the original file.

Two consequences worth internalizing. A property you baked into `conf/gravitino.conf` survives only
if the container has no default for it, so a value like a custom `httpPort` in a mounted file is
silently replaced. And the container's defaults are not the server's defaults: the container pins
`minThreads` to 24 and `maxThreads` to 200, where a server started outside a container computes both
from the processor count.

Set `SKIP_CONFIG_REWRITE=true` to disable both passes and run the configuration file exactly as
written. Use this when the file comes from a Kubernetes ConfigMap.

### Supported Environment Variables

The entrypoint recognizes the variables below and ignores every other `GRAVITINO_` variable. The
Container Default column gives the value the first pass writes when the variable is unset; `(none)`
means the property is left alone.

| Environment Variable                                     | Configuration Key                                    | Container Default                                    |
|----------------------------------------------------------|------------------------------------------------------|------------------------------------------------------|
| `GRAVITINO_SERVER_SHUTDOWN_TIMEOUT`                      | `gravitino.server.shutdown.timeout`                  | `3000`                                               |
| `GRAVITINO_SERVER_WEBSERVER_HOST`                        | `gravitino.server.webserver.host`                    | `0.0.0.0`                                            |
| `GRAVITINO_SERVER_WEBSERVER_HTTP_PORT`                   | `gravitino.server.webserver.httpPort`                | `8090`                                               |
| `GRAVITINO_SERVER_WEBSERVER_MIN_THREADS`                 | `gravitino.server.webserver.minThreads`              | `24`                                                 |
| `GRAVITINO_SERVER_WEBSERVER_MAX_THREADS`                 | `gravitino.server.webserver.maxThreads`              | `200`                                                |
| `GRAVITINO_SERVER_WEBSERVER_STOP_TIMEOUT`                | `gravitino.server.webserver.stopTimeout`             | `30000`                                              |
| `GRAVITINO_SERVER_WEBSERVER_IDLE_TIMEOUT`                | `gravitino.server.webserver.idleTimeout`             | `30000`                                              |
| `GRAVITINO_SERVER_WEBSERVER_THREAD_POOL_WORK_QUEUE_SIZE` | `gravitino.server.webserver.threadPoolWorkQueueSize` | `100`                                                |
| `GRAVITINO_SERVER_WEBSERVER_REQUEST_HEADER_SIZE`         | `gravitino.server.webserver.requestHeaderSize`       | `131072`                                             |
| `GRAVITINO_SERVER_WEBSERVER_RESPONSE_HEADER_SIZE`        | `gravitino.server.webserver.responseHeaderSize`      | `131072`                                             |
| `GRAVITINO_SERVER_BULK_MAX_ITEMS`                        | `gravitino.server.bulk.maxItems`                     | `100`                                                |
| `GRAVITINO_SERVER_WEBSERVER_INCLUDE_ERROR_STACK_TRACE`    | `gravitino.server.webserver.includeErrorStackTrace`  | `true`                                               |
| `GRAVITINO_ENTITY_STORE`                                 | `gravitino.entity.store`                             | `relational`                                         |
| `GRAVITINO_ENTITY_STORE_RELATIONAL`                      | `gravitino.entity.store.relational`                  | `JDBCBackend`                                        |
| `GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_URL`             | `gravitino.entity.store.relational.jdbcUrl`          | `jdbc:h2`                                            |
| `GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_DRIVER`          | `gravitino.entity.store.relational.jdbcDriver`       | `org.h2.Driver`                                      |
| `GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_USER`            | `gravitino.entity.store.relational.jdbcUser`         | `gravitino`                                          |
| `GRAVITINO_ENTITY_STORE_RELATIONAL_JDBC_PASSWORD`        | `gravitino.entity.store.relational.jdbcPassword`     | `gravitino`                                          |
| `GRAVITINO_CATALOG_CACHE_EVICTION_INTERVAL_MS`           | `gravitino.catalog.cache.evictionIntervalMs`         | `3600000`                                            |
| `GRAVITINO_AUTHORIZATION_ENABLE`                         | `gravitino.authorization.enable`                     | `false`                                              |
| `GRAVITINO_AUTHORIZATION_SERVICE_ADMINS`                 | `gravitino.authorization.serviceAdmins`              | `anonymous`                                          |
| `GRAVITINO_AUX_SERVICE_NAMES`                            | `gravitino.auxService.names`                         | `iceberg-rest`                                       |
| `GRAVITINO_ICEBERG_REST_HOST`                            | `gravitino.iceberg-rest.host`                        | `0.0.0.0`                                            |
| `GRAVITINO_ICEBERG_REST_HTTP_PORT`                       | `gravitino.iceberg-rest.httpPort`                    | `9001`                                               |
| `GRAVITINO_ICEBERG_REST_URI`                             | `gravitino.iceberg-rest.uri`                         | (none)                                               |
| `GRAVITINO_ICEBERG_REST_CLASSPATH`                       | `gravitino.iceberg-rest.classpath`                   | `iceberg-rest-server/libs, iceberg-rest-server/conf` |
| `GRAVITINO_ICEBERG_REST_IO_IMPL`                         | `gravitino.iceberg-rest.io-impl`                     | (none)                                               |
| `GRAVITINO_ICEBERG_REST_CATALOG_BACKEND`                 | `gravitino.iceberg-rest.catalog-backend`             | `memory`                                             |
| `GRAVITINO_ICEBERG_REST_JDBC_DRIVER`                     | `gravitino.iceberg-rest.jdbc-driver`                 | (none)                                               |
| `GRAVITINO_ICEBERG_REST_JDBC_USER`                       | `gravitino.iceberg-rest.jdbc-user`                   | (none)                                               |
| `GRAVITINO_ICEBERG_REST_JDBC_PASSWORD`                   | `gravitino.iceberg-rest.jdbc-password`               | (none)                                               |
| `GRAVITINO_ICEBERG_REST_WAREHOUSE`                       | `gravitino.iceberg-rest.warehouse`                   | `/tmp/`                                              |
| `GRAVITINO_ICEBERG_REST_CREDENTIAL_PROVIDERS`            | `gravitino.iceberg-rest.credential-providers`        | (none)                                               |
| `GRAVITINO_ICEBERG_REST_GCS_SERVICE_ACCOUNT_FILE`        | `gravitino.iceberg-rest.gcs-service-account-file`    | (none)                                               |
| `GRAVITINO_ICEBERG_REST_GCS_IMPERSONATE_SERVICE_ACCOUNT` | `gravitino.iceberg-rest.gcs-impersonate-service-account` | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_ACCESS_KEY`                   | `gravitino.iceberg-rest.s3-access-key-id`            | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_SECRET_KEY`                   | `gravitino.iceberg-rest.s3-secret-access-key`        | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_ENDPOINT`                     | `gravitino.iceberg-rest.s3-endpoint`                 | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_REGION`                       | `gravitino.iceberg-rest.s3-region`                   | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_PATH_STYLE_ACCESS`            | `gravitino.iceberg-rest.s3-path-style-access`        | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_ROLE_ARN`                     | `gravitino.iceberg-rest.s3-role-arn`                 | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_EXTERNAL_ID`                  | `gravitino.iceberg-rest.s3-external-id`              | (none)                                               |
| `GRAVITINO_ICEBERG_REST_S3_TOKEN_SERVICE_ENDPOINT`       | `gravitino.iceberg-rest.s3-token-service-endpoint`   | (none)                                               |
| `GRAVITINO_ICEBERG_REST_AZURE_STORAGE_ACCOUNT_NAME`      | `gravitino.iceberg-rest.azure-storage-account-name`  | (none)                                               |
| `GRAVITINO_ICEBERG_REST_AZURE_STORAGE_ACCOUNT_KEY`       | `gravitino.iceberg-rest.azure-storage-account-key`   | (none)                                               |
| `GRAVITINO_ICEBERG_REST_AZURE_TENANT_ID`                 | `gravitino.iceberg-rest.azure-tenant-id`             | (none)                                               |
| `GRAVITINO_ICEBERG_REST_AZURE_CLIENT_ID`                 | `gravitino.iceberg-rest.azure-client-id`             | (none)                                               |
| `GRAVITINO_ICEBERG_REST_AZURE_CLIENT_SECRET`             | `gravitino.iceberg-rest.azure-client-secret`         | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_ACCESS_KEY`                  | `gravitino.iceberg-rest.oss-access-key-id`           | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_SECRET_KEY`                  | `gravitino.iceberg-rest.oss-secret-access-key`       | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_ENDPOINT`                    | `gravitino.iceberg-rest.oss-endpoint`                | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_REGION`                      | `gravitino.iceberg-rest.oss-region`                  | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_ROLE_ARN`                    | `gravitino.iceberg-rest.oss-role-arn`                | (none)                                               |
| `GRAVITINO_ICEBERG_REST_OSS_EXTERNAL_ID`                 | `gravitino.iceberg-rest.oss-external-id`             | (none)                                               |

The image bundles MySQL and PostgreSQL JDBC drivers in `jdbc-drivers/` and links them into `libs/`
and `iceberg-rest-server/libs/` at startup. For cloud storage backends, put the matching Iceberg
bundle jars in `iceberg-bundles/` and they are linked into
`catalogs/lakehouse-iceberg/libs/` and `iceberg-rest-server/libs/` the same way.

### Checking What the Container Did

Read back the rewritten file:

```shell
docker exec -it {container_id} cat /opt/gravitino/conf/gravitino.conf
```

Then confirm the server, and the auxiliary IRC service if you started one:

```shell
curl http://127.0.0.1:8090/health/ready
curl http://127.0.0.1:9001/iceberg/v1/config
```

## Accessing Apache Hadoop

Gravitino reaches Hadoop as a single operating system user, so that user needs the HDFS and YARN
permissions for everything the server will touch. Without them, operations fail with
`Permission denied`. Either grant the user that starts the server the permissions it needs, or set
`HADOOP_USER_NAME` to a user that already has them before starting. For a local deployment, set it
in `conf/gravitino-env.sh`.

## Related

- [Relational Backend Storage](how-to-use-relational-backend-storage.md), for pointing the entity
  store at MySQL or PostgreSQL, including schema initialization and driver installation
- [Iceberg REST Catalog Service](iceberg-rest-service.md), for the `gravitino.iceberg-rest.*`
  properties of the auxiliary service named by `gravitino.auxService.names`
- [How to Authenticate](security/how-to-authenticate.md), for the `gravitino.authenticator.*`
  properties behind each value of `gravitino.authenticators`
- [Local users and groups](security/local-users-and-groups.md), for holding users, password
  hashes, and group membership in Gravitino's own relational store
- [Access Control](security/access-control.md), for the privilege model the authorizer enforces once
  `gravitino.authorization.enable` is set: roles, grants, ownership, and metalake administration
- [Authorization Pushdown](security/authorization-pushdown.md), for propagating those privileges
  into the underlying systems through Apache Ranger or a native permission model
- [Credential Vending](security/credential-vending.md), for issuing temporary storage credentials to
  engines instead of distributing long-lived keys
- [Secret Manager](security/secret-manager.md), for storing connection secrets as URNs and reading
  them back through `getSecrets`
- [HTTPS](security/how-to-use-https.md), for the `gravitino.server.webserver.*` key store, trust
  store, and client certificate properties
- [CORS](security/how-to-use-cors.md), for letting browser clients served from another origin call
  the API
- [Security](security/how-to-authenticate.md)
