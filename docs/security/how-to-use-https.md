---
title: "HTTPS"
slug: "/security/how-to-use-https"
keywords:
  - security
  - https
  - tls
license: "This software is licensed under the Apache License version 2."
---

## Overview

HTTPS encrypts request headers, which matters most when those headers carry credentials. Any deployment using OAuth 2.0 or [local users and groups](local-users-and-groups.md) should enable it, since both put a token or a password in a header on every request.

A server instance serves one protocol. Enabling HTTPS stops the plain HTTP listener rather than adding to it, so clients configured against the HTTP port need updating at the same time.

## Configuration

The Gravitino server and the Iceberg REST service are configured separately with the same property names under different prefixes. Use `gravitino.server.webserver.` for the Gravitino server and `gravitino.iceberg-rest.` for the Iceberg REST service.

| Property Name | Description | Default Value | Required |
|---------------|-------------|---------------|----------|
| `enableHttps` | Enables HTTPS | `false` | No |
| `httpsPort` | HTTPS port for the Jetty web server | `8433` and `9433` | No |
| `keyStorePath` | Path to the key store file | (none) | Yes |
| `keyStorePassword` | Password for the key store | (none) | Yes |
| `managerPassword` | Manager password for the key store | (none) | Yes |
| `keyStoreType` | Key store type | `JKS` | No |
| `tlsProtocol` | TLS protocol to use, which the JVM must support | (none) | No |
| `enableCipherAlgorithms` | Cipher algorithms to enable | (empty) | No |
| `enableClientAuth` | Requires clients to authenticate with a certificate | `false` | No |
| `trustStorePath` | Path to the trust store file | (none) | Yes with client authentication |
| `trustStorePassword` | Password for the trust store | (none) | Yes with client authentication |
| `trustStoreType` | Trust store type | `JKS` | No |

The default HTTPS port is `8433` for the Gravitino server and `9433` for the Iceberg REST service. Everything in the Required column applies once `enableHttps` is `true`.

For the values `tlsProtocol` and `enableCipherAlgorithms` accept, see the "Additional JSSE Standard Names" section of the Java security guide, under [protocols](https://docs.oracle.com/javase/8/docs/technotes/guides/security/StandardNames.html#jssenames) and [cipher suites](https://docs.oracle.com/javase/8/docs/technotes/guides/security/StandardNames.html#ciphersuites) respectively.

## Local Development Example

The following example generates a self-signed certificate for testing HTTPS locally. It uses a dedicated client truststore to establish trust without modifying the JVM's default truststore. This setup is intended for local development rather than production deployments.

**1. Generate a key store.**

```shell
mkdir -p gravitino-tls-test
cd gravitino-tls-test

"$JAVA_HOME/bin/keytool" -genkeypair -alias localhost \
  -keyalg RSA -keysize 4096 -keypass {key_password} \
  -sigalg SHA256withRSA \
  -keystore localhost.jks -storetype JKS -storepass {store_password} \
  -dname "cn=localhost,ou=localhost,o=localhost,l=beijing,st=beijing,c=cn" \
  -ext "SAN=dns:localhost" \
  -validity 36500
```

**2. Export the certificate.**

```shell
"$JAVA_HOME/bin/keytool" -export -alias localhost -keystore localhost.jks \
  -file localhost.crt -storepass {store_password}
```

**3. Create a separate trust store** so a local Java client will accept the server certificate.

```shell
"$JAVA_HOME/bin/keytool" -importcert -alias localhost \
  -file localhost.crt \
  -keystore client-truststore.p12 \
  -storetype PKCS12 \
  -storepass {truststore_password} \
  -noprompt
```

Replace `{truststore_password}` with your chosen truststore password. Use the same password when configuring the Java client in step 5.

**4. Configure the server.** Append the following to `conf/gravitino.conf`, then start Gravitino. Configuration files do not resolve environment variables, so specify the absolute path to the keystore generated in step 1.

```properties
gravitino.server.webserver.host = localhost
gravitino.server.webserver.enableHttps = true
gravitino.server.webserver.keyStorePath = /absolute/path/to/gravitino-tls-test/localhost.jks
gravitino.server.webserver.keyStorePassword = {store_password}
gravitino.server.webserver.managerPassword = {key_password}
```

**5. Connect.** From Java, configure the client to trust the server certificate using the dedicated client truststore:

```java
import java.nio.file.Path;

import org.apache.gravitino.client.GravitinoClient;
import org.apache.gravitino.client.GravitinoVersion;
import org.apache.gravitino.client.TLSConfigurer;
import org.apache.gravitino.client.TLSConfigurers;

public class Main {
  public static void main(String[] args) {
    String uri = "https://localhost:8433";

    TLSConfigurer tlsConfigurer =
        TLSConfigurers.withTrustStore(
            Path.of("/absolute/path/to/gravitino-tls-test/client-truststore.p12"),
            "truststore_password");

    GravitinoClient client =
        GravitinoClient.builder(uri)
            .withMetalake("metalake")
            .withTlsConfigurer(tlsConfigurer)
            .build();

    GravitinoVersion gravitinoVersion = client.getVersion();
    System.out.println(gravitinoVersion);
  }
}
```

Replace `"truststore_password"` with the password configured in step 3.

From `curl`, convert the certificate to PEM first:

```shell
openssl x509 -inform der -in localhost.crt -out certificate.pem
curl -v -X GET --cacert ./certificate.pem \
  -H "Accept: application/vnd.gravitino.v1+json" \
  https://localhost:8433/api/version
```

## Iceberg REST Clients and Mutual TLS

For an engine using Iceberg's Java REST catalog, configure TLS through JVM system properties
when launching the engine. Iceberg does not supply a default `TLSConfigurer` implementation, but
without a custom configurer its HTTP connection manager uses system properties, including
`javax.net.ssl.keyStore` and `javax.net.ssl.trustStore`. This is the standard way to present a
client certificate; no additional TLS configurer JAR is required.

Set these JVM options before the engine initializes its REST catalog:

```text
-Djavax.net.ssl.keyStore=/path/to/client-keystore.p12
-Djavax.net.ssl.keyStorePassword=<keystore_password>
-Djavax.net.ssl.keyStoreType=PKCS12
-Djavax.net.ssl.trustStore=/path/to/client-truststore.p12
-Djavax.net.ssl.trustStorePassword=<truststore_password>
-Djavax.net.ssl.trustStoreType=PKCS12
```

The client key store must contain the client's private key and certificate chain. The client trust
store must trust the server's certificate authority. When the server requires client authentication
with `enableClientAuth=true`, its trust store must trust the client's certificate authority. Use
the `gravitino.iceberg-rest.` prefix for these server settings. TLS client authentication is
separate from HTTP authentication and authorization; continue to supply any required OAuth token
or other authentication headers.

For example, in Spark local mode, pass the JVM settings through `--driver-java-options` and use
an HTTPS catalog URI:

```shell
spark-sql --master 'local[2]' \
  --driver-java-options "-Djavax.net.ssl.keyStore=/path/to/client-keystore.p12 -Djavax.net.ssl.keyStorePassword=<keystore_password> -Djavax.net.ssl.keyStoreType=PKCS12 -Djavax.net.ssl.trustStore=/path/to/client-truststore.p12 -Djavax.net.ssl.trustStorePassword=<truststore_password> -Djavax.net.ssl.trustStoreType=PKCS12" \
  --conf spark.sql.catalog.rest=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.rest.type=rest \
  --conf spark.sql.catalog.rest.uri=https://localhost:9433/iceberg
```

This assumes the matching Iceberg Spark runtime JAR is already on the engine's classpath. In a
distributed deployment, supply the options and certificate files to every JVM that creates an
Iceberg REST client, using the engine's driver and worker configuration.

### Different Certificates per Catalog

JVM system properties provide one shared key-store and trust-store configuration for all catalogs
in that JVM; they do not select a different client certificate per catalog. When catalogs need
different certificates, implement Iceberg's `org.apache.iceberg.rest.auth.TLSConfigurer`, put its
JAR on the engine's classpath, and set the Iceberg catalog property
`rest.client.tls.configurer-impl` to the implementation's class name. For Spark, set it as
`spark.sql.catalog.<catalog>.rest.client.tls.configurer-impl`. The implementation can read each
catalog's properties to build its SSL context.

Iceberg's configurer is a separate interface from the Gravitino Java client's
`org.apache.gravitino.client.TLSConfigurer`. The Gravitino client configurer cannot be passed to
an Iceberg REST catalog. See Iceberg's
[HTTP client TLS configuration](https://github.com/apache/iceberg/blob/apache-iceberg-1.11.0/core/src/main/java/org/apache/iceberg/rest/HTTPClient.java)
for the system-property fallback and configurer loading.

## Further Reading

- [Configurations](../gravitino-server-config.md) for the rest of the web server settings
- [How to Authenticate](how-to-authenticate.md) for the authentication methods HTTPS protects
- [Java Client](../how-to-use-gravitino-client.md) for custom TLS configurations, mutual TLS, and protocol/cipher-suite restrictions
