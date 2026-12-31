---
title: "Gravitino Virtual File System"
slug: "/how-to-use-gvfs"
license: "This software is licensed under the Apache License version 2."
---

## Introduction

`Fileset` is a concept brought in by Apache Gravitino, which is a logical collection of files and
directories, with `fileset` you can manage non-tabular data through Gravitino. For
details, you can read [How to manage fileset metadata using Gravitino](./manage-fileset-metadata-using-gravitino.md).

To use `fileset` managed by Gravitino, Gravitino provides a virtual file system layer called
the Gravitino Virtual File System (GVFS):
* In Java, it's built on top of the Hadoop Compatible File System(HCFS) interface.
* In Python, it's built on top of the [fsspec](https://filesystem-spec.readthedocs.io/en/stable/index.html)
  interface.

GVFS is a virtual layer that manages the files and directories in the fileset through a virtual
path, without needing to understand the specific storage details of the fileset. You can access
the files or folders as shown below:

```text
gvfs://fileset/${catalog_name}/${schema_name}/${fileset_name}/sub_dir/
```

In python GVFS, you can also access the files or folders as shown below:

```text
fileset/${catalog_name}/${schema_name}/${fileset_name}/sub_dir/
```

Here `gvfs` is the scheme of the GVFS, `fileset` is the root directory of the GVFS which can't
modified, and `${catalog_name}/${schema_name}/${fileset_name}` is the virtual path of the fileset.
Access the files and folders under this virtual path by concatenating a file or folder
name to the virtual path.

The usage pattern for GVFS is the same as HDFS or S3. GVFS internally manages
the path mapping and convert automatically.

## Manage Files with Java GVFS

### Prerequisites

 - GVFS requires Hadoop 3.3.1 or later.

### Configuration

| Configuration item                                    | Description                                                                                                                                                                                                                                                                                                                                                            | Default value                                                  | Required                            |
|-------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------|-------------------------------------|
| `fs.AbstractFileSystem.gvfs.impl`                     | The Gravitino Virtual File System abstract class, set it to `org.apache.gravitino.filesystem.hadoop.Gvfs`.                                                                                                                                                                                                                                                             | (none)                                                         | Yes                                 |
| `fs.gvfs.impl`                                        | The Gravitino Virtual File System implementation class, set it to `org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem`.                                                                                                                                                                                                                                 | (none)                                                         | Yes                                 |
| `fs.gvfs.impl.disable.cache`                          | Disable the Gravitino Virtual File System cache in the Hadoop environment. If you need to proxy multi-user operations, set this value to `true` and create a separate File System for each user.                                                                                                                                                                       | `false`                                                        | No                                  |
| `fs.gravitino.server.uri`                             | The Gravitino server URI which GVFS needs to load the fileset metadata.                                                                                                                                                                                                                                                                                                | (none)                                                         | Yes                                 |
| `fs.gravitino.client.metalake`                        | The metalake to which the fileset belongs.                                                                                                                                                                                                                                                                                                                             | (none)                                                         | Yes                                 |
| `fs.gravitino.client.authType`                        | The auth type the Gravitino client uses with the Gravitino Virtual File System. Supports `simple`, `basic`, `oauth2`, and `kerberos`.                                                                                                                                                                                                                                  | `simple`                                                       | No                                  |
| `fs.gravitino.client.basic.username`                  | The username for the Gravitino client when using `basic` auth type with the local user store.                                                                                                                                                                                                                                                                          | (none)                                                         | Yes if you use `basic` auth type    |
| `fs.gravitino.client.basic.password`                  | The password for the Gravitino client when using `basic` auth type with the local user store.                                                                                                                                                                                                                                                                          | (none)                                                         | Yes if you use `basic` auth type    |
| `fs.gravitino.client.oauth2.serverUri`                | The auth server URI for the Gravitino client when using `oauth2` auth type with the Gravitino Virtual File System.                                                                                                                                                                                                                                                     | (none)                                                         | Yes if you use `oauth2` auth type   |
| `fs.gravitino.client.oauth2.credential`               | The auth credential for the Gravitino client when using `oauth2` auth type in the Gravitino Virtual File System.                                                                                                                                                                                                                                                       | (none)                                                         | Yes if you use `oauth2` auth type   |
| `fs.gravitino.client.oauth2.path`                     | The auth server path for the Gravitino client when using `oauth2` auth type with the Gravitino Virtual File System. Please remove the first slash `/` from the path, for example `oauth/token`.                                                                                                                                                                        | (none)                                                         | Yes if you use `oauth2` auth type   |
| `fs.gravitino.client.oauth2.scope`                    | The auth scope for the Gravitino client when using `oauth2` auth type with the Gravitino Virtual File System.                                                                                                                                                                                                                                                          | (none)                                                         | Yes if you use `oauth2` auth type   |
| `fs.gravitino.client.kerberos.principal`              | The auth principal for the Gravitino client when using `kerberos` auth type with the Gravitino Virtual File System.                                                                                                                                                                                                                                                    | (none)                                                         | Yes if you use `kerberos` auth type |
| `fs.gravitino.client.kerberos.keytabFilePath`         | The auth keytab file path for the Gravitino client when using `kerberos` auth type in the Gravitino Virtual File System.                                                                                                                                                                                                                                               | (none)                                                         | No                                  |
| `fs.gravitino.fileset.cache.maxCapacity`              | The cache capacity of the Gravitino Virtual File System.                                                                                                                                                                                                                                                                                                               | `20`                                                           | No                                  |
| `fs.gravitino.fileset.cache.evictionMillsAfterAccess` | The value of time that the cache expires after accessing in the Gravitino Virtual File System. The value is in `milliseconds`.                                                                                                                                                                                                                                         | `3600000`                                                      | No                                  |
| `fs.gravitino.fileset.cache.closeOnEviction`          | Whether to close the underlying FileSystem immediately on cache eviction. Default is `false`: close is deferred to GVFS shutdown to avoid breaking long-lived streams. Set to `true` to fall back to the legacy behaviour (closing immediately on eviction).                                                                                                           | `false`                                                        | No                                  |
| `fs.gravitino.current.location.name`                  | The configuration used to select the location of the fileset. If this configuration is not set, the value of environment variable configured by `fs.gravitino.current.location.name.env.var` will be checked. If neither is set, the value of fileset property `default-location-name` will be used as the location name.                                              | the value of fileset property `default-location-name`          | No                                  |
| `fs.gravitino.current.location.name.env.var`          | The environment variable name to get the current location name.                                                                                                                                                                                                                                                                                                        | `CURRENT_LOCATION_NAME`                                        | No                                  |
| `fs.gravitino.operations.class`                       | The operations class to provide the FS operations for the Gravitino Virtual File System. Users can extends `BaseGVFSOperations` to implement their own operations and configure the class name in this conf to use custom FS operations.                                                                                                                               | `org.apache.gravitino.filesystem.hadoop.DefaultGVFSOperations` | No                                  |
| `fs.gravitino.hook.class`                             | The hook class to inject into the <br/>Gravitino Virtual File System. Users can implement their own `GravitinoVirtualFileSystemHook` and configure the class name in this conf to inject custom code.                                                                                                                                                                  | `org.apache.gravitino.filesystem.hadoop.NoOpHook`              | No                                  |
| `fs.gravitino.client.request.header.`                 | The configuration key prefix for the Gravitino client request header. You can set the request header for the Gravitino client.                                                                                                                                                                                                                                         | (none)                                                         | No                                  |
| `fs.gravitino.enableCredentialVending`                | Whether to enable credential vending for the Gravitino Virtual File System.                                                                                                                                                                                                                                                                                            | `false`                                                        | No                                  |
| `fs.gravitino.client.`                                | The configuration key prefix for the Gravitino client config.                                                                                                                                                                                                                                                                                                          | (none)                                                         | No                                  |
| `fs.gravitino.filesetMetadataCache.cache.enable`      | Whether to cache the fileset, fileset schema or fileset catalog metadata in the Gravitino Virtual File System. Note that this cache causes a side effect: while an entry is cached, the client does not see changes to the fileset, its schema or its catalog, including their properties. Secrets are still fetched for every operation.                                                                                                             | `false`                                                        | No                                  |
| `fs.gravitino.autoCreateLocation`                     | The configuration key for whether to enable auto-creation of fileset location when the server-side filesystem ops are disabled and the location does not exist.                                                                                                                                                                                                        | `true`                                                         | No                                  |
| `fs.gravitino.kerberos.access.filesets`               | Comma-separated fileset paths, such as `gvfs://fileset/catalog/schema/fileset`, to collect Hadoop delegation tokens for. Needed on Kerberized HDFS when a job reads filesets stored outside `fs.defaultFS`. See [Via Apache Spark](#via-apache-spark).                                                                                                                 | (none)                                                         | No                                  |
| `fs.path.config.<name>`                               | Defines a logical location entry. Set `fs.path.config.<name>` to the real base URI (for example, `hdfs://cluster1/`). Any key that starts with the same prefix (such as `fs.path.config.<name>.config.resource`) is treated as a location-scoped property and will be forwarded to the underlying filesystem client. Note: location names must not contain (`.`, `_`). | (none)                                                         | No                                  |

To configure the Gravitino client, use properties prefixed with `fs.gravitino.client.`. These properties will be passed to the Gravitino client after removing the `fs.` prefix.

:::note
When users work with a multi-cluster fileset catalog, they can configure separate sets of properties for the base paths
of the different clusters, using the `fs.path.config.<name>` properties described above.

For example, a complex catalog structure might look like this:

```text
catalog1 -> hdfs://cluster1/catalog1
    schema1 -> hdfs://cluster1/catalog1/schema1
        fileset1 -> hdfs://cluster1/catalog1/schema1/fileset1
        fileset2 -> hdfs://cluster1/catalog1/schema1/fileset2
    schema2 -> hdfs://cluster2/tmp/schema2
        fileset3 -> hdfs://cluster2/tmp/schema2/fsd
        fileset4 -> hdfs://cluster3/customers
```

In this case, users can configure different client properties for each base path:

```text
fs.path.config.cluster1 = hdfs://cluster1/
fs.path.config.cluster1.config.resource= /etc/core-site.xml,/etc/hdfs-site.xml

fs.path.config.cluster2 = hdfs://cluster2/
fs.path.config.cluster2.config.resource= /etc/fs2/core-site.xml,/etc/fs2/hdfs-site.xml

fs.path.config.cluster3 = hdfs://cluster3/
fs.path.config.cluster3.config.resource=/etc/fs3/core-site.xml,/etc/fs3/hdfs-site.xml
```

The plain `fs.path.config.<name>` entry specifies the base path of the filesystem. Any additional key under the same prefix (`fs.path.config.<name>.<config_key>`) is treated as a location-scoped configuration (for example, `config.resource` for HDFS) and is forwarded directly to the underlying filesystem client.
:::

**Example:** Setting `fs.gravitino.client.socketTimeoutMs` is equivalent to setting `gravitino.client.socketTimeoutMs` for the Gravitino client.

**Note:** Invalid configuration properties will result in exceptions. Please see [Gravitino Java client configurations](./how-to-use-gravitino-client.md#java-client-configuration) for more support client configuration.

A fileset backed by cloud storage needs the credential properties of that backend on top of the
properties above, and the matching bundle jar on the classpath. See
[Amazon S3](./fileset-catalog-with-s3.md#amazon-s3-properties),
[Google Cloud Storage](./fileset-catalog-with-gcs.md#google-cloud-storage-properties),
[Azure Data Lake Storage](./fileset-catalog-with-adls.md#azure-data-lake-storage-properties),
[Alibaba Cloud OSS](./fileset-catalog-with-oss.md#alibaba-cloud-oss-properties) and
[Tencent Cloud COS](./fileset-catalog-with-cos.md#tencent-cloud-cos-properties) for the property
names and a runnable example for each backend.

#### Custom Fileset

Users can define their own fileset type and configure the corresponding
properties, for more, refer to [Custom Fileset](./fileset-catalog.md#implement-a-custom-hcfs-file-system-fileset).
So, if you want to access the custom fileset through GVFS, you need to configure the corresponding properties.

| Configuration item       | Description                                                                                             | Default value | Required |
|--------------------------|---------------------------------------------------------------------------------------------------------|---------------|----------|
| `your-custom-properties` | The properties will be used to create a FileSystem instance in `CustomFileSystemProvider#getFileSystem` | (none)        | No       |

Configure these properties in two ways:

1. Before obtaining the `FileSystem` in the code, construct a `Configuration` object and set its properties:

    ```java
    Configuration conf = new Configuration();
    conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
    conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
    conf.set("fs.gravitino.server.uri","http://localhost:8090");
    conf.set("fs.gravitino.client.metalake","test_metalake");
    Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
    FileSystem fs = filesetPath.getFileSystem(conf);
    ```

2. Configure the properties in the `core-site.xml` file of the Hadoop environment:

    ```xml
      <property>
        <name>fs.AbstractFileSystem.gvfs.impl</name>
        <value>org.apache.gravitino.filesystem.hadoop.Gvfs</value>
      </property>

      <property>
        <name>fs.gvfs.impl</name>
        <value>org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem</value>
      </property>

      <property>
        <name>fs.gravitino.server.uri</name>
        <value>http://localhost:8090</value>
      </property>

      <property>
        <name>fs.gravitino.client.metalake</name>
        <value>test_metalake</value>
      </property>
    ```

### Examples

First make sure to obtain the Gravitino Virtual File System runtime jar, which you can get in
two ways:

1. Download from the maven central repository. You can download the runtime jar named
   `gravitino-filesystem-hadoop3-runtime-{version}.jar` from [Maven repository](https://mvnrepository.com/).

2. Compile from the source code:

   Download or clone the [Gravitino source code](https://github.com/apache/gravitino), and compile it
   locally using the following command in the Gravitino source code directory:

    ```shell
       ./gradlew :clients:filesystem-hadoop3-runtime:build -x test
    ```

:::note
For fileset with multiple locations, you can specify which location to access using one of these methods (in priority order):
1. Set the `fs.gravitino.current.location.name` configuration property
2. Export the environment variable `CURRENT_LOCATION_NAME`
3. If neither is specified, the system will use the value of `default-location-name` from the fileset properties
:::

#### Via Hadoop Shell Command

Use the Hadoop shell command to perform operations on the fileset storage. For example:

```shell
# 1. Configure the hadoop `core-site.xml` configuration
# You should put the required properties into this file

# set the location name if you want to access a specific location
# export CURRENT_LOCATION_NAME=${the_fileset_location_name}
vi ${HADOOP_HOME}/etc/hadoop/core-site.xml

# 2. Place the GVFS runtime jar into your Hadoop environment
cp gravitino-filesystem-hadoop3-runtime-{version}.jar ${HADOOP_HOME}/share/hadoop/common/lib/

# 3. Complete the Kerberos authentication setup of the Hadoop environment (if necessary).
# You need to ensure that the Kerberos has permission on the HDFS directory.
kinit -kt your_kerberos.keytab your_kerberos@xxx.com

# 4. Try to list the fileset
./${HADOOP_HOME}/bin/hadoop dfs -ls gvfs://fileset/test_catalog/test_schema/test_fileset_1
```

#### Via Java Code

Perform operations on the files or directories managed by fileset through Java code.
Make sure that your code is using the correct Hadoop environment, and that your environment
has the `gravitino-filesystem-hadoop3-runtime-{version}.jar` dependency.

For example:

```java
Configuration conf = new Configuration();
conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
conf.set("fs.gravitino.server.uri","http://localhost:8090");
conf.set("fs.gravitino.client.metalake","test_metalake");
// set the location name if you want to access a specific location
// conf.set("fs.gravitino.current.location.name","test_location_name");
Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
FileSystem fs = filesetPath.getFileSystem(conf);
fs.getFileStatus(filesetPath);
```

#### Via Apache Spark

1. Add the GVFS runtime jar to the Spark environment.

   You can use `--packages` or `--jars` in the Spark submit shell to include the Gravitino Virtual
   File System runtime jar, like so:

    ```shell
    ./${SPARK_HOME}/bin/spark-submit --packages org.apache.gravitino:gravitino-filesystem-hadoop3-runtime:${version}
    ```

   If you want to include the Gravitino Virtual File System runtime jar in your Spark installation, add it to the `${SPARK_HOME}/jars/` folder.

2. Configure the Hadoop configuration when submitting the job.

   You can configure in the shell command in this way:

    ```shell
    --conf spark.hadoop.fs.AbstractFileSystem.gvfs.impl=org.apache.gravitino.filesystem.hadoop.Gvfs
    --conf spark.hadoop.fs.gvfs.impl=org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem
    --conf spark.hadoop.fs.gravitino.server.uri=${your_gravitino_server_uri}
    --conf spark.hadoop.fs.gravitino.client.metalake=${your_gravitino_metalake}
    # set the location name if you want to access a specific location
    # --conf spark.hadoop.fs.gravitino.current.location.name=${the_fileset_location_name}
    ```

3. Perform operations on the fileset storage in your code.

   Finally, you can access the fileset storage in your Spark program:

    ```scala
    // Scala code
    val spark = SparkSession.builder()
          .appName("Gvfs Example")
          .getOrCreate()

    val rdd = spark.sparkContext.textFile("gvfs://fileset/test_catalog/test_schema/test_fileset_1")

    rdd.foreach(println)
    ```

4. Collect delegation tokens for filesets on Kerberized HDFS (if necessary).

   On YARN with Kerberized HDFS, executors authenticate to HDFS with delegation tokens that Spark
   collects when the application starts. Spark gets a token for `fs.defaultFS` by itself. If a
   fileset is stored on another HDFS cluster, list it so that GVFS collects a token for that
   cluster too:

    ```shell
    --conf spark.kerberos.access.hadoopFileSystems=gvfs://fileset
    --conf spark.hadoop.fs.gravitino.kerberos.access.filesets=gvfs://fileset/test_catalog/test_schema/test_fileset_1,gvfs://fileset/test_catalog/test_schema/test_fileset_2
    ```

   `gvfs://fileset` makes Spark ask GVFS for tokens, and GVFS then collects one for each fileset
   listed in `fs.gravitino.kerberos.access.filesets`. Listing the filesets in
   `spark.kerberos.access.hadoopFileSystems` instead doesn't work: Spark asks GVFS for tokens
   without passing the path, so GVFS never sees which filesets were listed there.

   GVFS only returns tokens owned by the current user. A fileset that authenticates with its own
   Kerberos principal and keytab (`authentication.kerberos.*`) without impersonation gets no token,
   since its executors log in with that keytab instead.

#### Via TensorFlow

For Tensorflow to support GVFS, you need to recompile the [tensorflow-io](https://github.com/tensorflow/io) module.

1. First, add a patch and recompile tensorflow-io.

   You need to add a [patch](https://github.com/tensorflow/io/pull/1970) to support GVFS on
   tensorflow-io. Then you can follow the [tutorial](https://github.com/tensorflow/io/blob/master/docs/development.md)
   to recompile your code and release the tensorflow-io module.

2. Then you need to configure the Hadoop configuration.

   You need to configure the Hadoop configuration and add `gravitino-filesystem-hadoop3-runtime-{version}.jar`,
   and set up the Kerberos environment according to the [Use GVFS via Hadoop shell command](#via-hadoop-shell-command) sections.

   Then you need to set your environment as follows:

   ```shell
   export HADOOP_HOME=${your_hadoop_home}
   export HADOOP_CONF_DIR=${your_hadoop_conf_home}
   # set the location name if you want to access a specific location
   # export CURRENT_LOCATION_NAME=${the_fileset_location_name}
   export PATH=$PATH:$HADOOP_HOME/libexec/hadoop-config.sh
   export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:$JAVA_HOME/jre/lib/amd64/server
   export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
   export CLASSPATH="$(hadoop classpath --glob)"
   ```

3. Import tensorflow-io and test.

   ```python
   import tensorflow as tf
   import tensorflow_io as tfio

   ## read a file
   print(tf.io.read_file('gvfs://fileset/test_catalog/test_schema/test_fileset_1/test.txt'))

   ## list directory
   print(tf.io.gfile.listdir('gvfs://fileset/test_catalog/test_schema/test_fileset_1/'))
   ```

### Authentication

Gravitino Virtual File System supports `simple`, `basic`, `oauth2`, and `kerberos` authentication to access the Gravitino server.

The type of `simple` is the default authentication type in Gravitino Virtual File System.

#### `simple` Authentication

First, make sure that your Gravitino server is also configured to use the `simple` authentication mode.

Then, you can configure the Hadoop configuration like this:

```java
// Simple type uses the environment variable `GRAVITINO_USER` as the client user.
// If the environment variable `GRAVITINO_USER` isn't set,
// the client uses the user of the machine that sends requests.
System.setProperty("GRAVITINO_USER", "test");

Configuration conf = new Configuration();
conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
conf.set("fs.gravitino.server.uri","http://localhost:8090");
conf.set("fs.gravitino.client.metalake","test_metalake");
// Configure the auth type to simple,
// or do not configure this configuration, gvfs will use simple type as default.
conf.set("fs.gravitino.client.authType", "simple");
Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
FileSystem fs = filesetPath.getFileSystem(conf);
```

#### `Basic` Authentication

To use `basic` authentication, configure the Gravitino server with the built-in local user store as described in [Local users and groups](security/local-users-and-groups.md).

Then, configure the Hadoop client with the local user's credentials:

```java
Configuration conf = new Configuration();
conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
conf.set("fs.gravitino.server.uri","http://localhost:8090");
conf.set("fs.gravitino.client.metalake","test_metalake");
conf.set("fs.gravitino.client.authType", "basic");
conf.set("fs.gravitino.client.basic.username", "${your_username}");
conf.set("fs.gravitino.client.basic.password", "${your_password}");
Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
FileSystem fs = filesetPath.getFileSystem(conf);
```

#### `OAuth` Authentication

If you want to use `oauth2` authentication for the Gravitino client in the Gravitino Virtual File System,
refer to this document to complete the configuration of the Gravitino server and the OAuth server: [Security](security/how-to-authenticate.md).

Then, you can configure the Hadoop configuration like this:

```java
Configuration conf = new Configuration();
conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
conf.set("fs.gravitino.server.uri","http://localhost:8090");
conf.set("fs.gravitino.client.metalake","test_metalake");
// Configure the auth type to oauth2.
conf.set("fs.gravitino.client.authType", "oauth2");
// Configure the OAuth configuration.
conf.set("fs.gravitino.client.oauth2.serverUri", "${your_oauth_server_uri}");
conf.set("fs.gravitino.client.oauth2.credential", "${your_client_credential}");
conf.set("fs.gravitino.client.oauth2.path", "${your_oauth_server_path}");
conf.set("fs.gravitino.client.oauth2.scope", "${your_client_scope}");
Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
FileSystem fs = filesetPath.getFileSystem(conf);
```

#### `Kerberos` Authentication

If you want to use `kerberos` authentication for the Gravitino client in the Gravitino Virtual File System,
refer to this document to complete the configuration of the Gravitino server: [Security](security/how-to-authenticate.md).

Then, you can configure the Hadoop configuration like this:

```java
Configuration conf = new Configuration();
conf.set("fs.AbstractFileSystem.gvfs.impl","org.apache.gravitino.filesystem.hadoop.Gvfs");
conf.set("fs.gvfs.impl","org.apache.gravitino.filesystem.hadoop.GravitinoVirtualFileSystem");
conf.set("fs.gravitino.server.uri","http://localhost:8090");
conf.set("fs.gravitino.client.metalake","test_metalake");
// Configure the auth type to kerberos.
conf.set("fs.gravitino.client.authType", "kerberos");
// Configure the Kerberos configuration.
conf.set("fs.gravitino.client.kerberos.principal", "${your_kerberos_principal}");
// Optional. You don't need to set the keytab if you use kerberos ticket cache.
conf.set("fs.gravitino.client.kerberos.keytabFilePath", "${your_kerberos_keytab}");
Path filesetPath = new Path("gvfs://fileset/test_catalog/test_schema/test_fileset_1");
FileSystem fs = filesetPath.getFileSystem(conf);
```

## Manage Files with Python GVFS

### Prerequisites

+ A Hadoop environment with HDFS or another Hadoop Compatible File System (HCFS) implementation such as S3 or GCS. GVFS requires Hadoop 3.3.1 or later.
+ Python 3.12 or later.

Attention: If you are using macOS or Windows operating system, you need to follow the steps in the
[Hadoop official building documentation](https://github.com/apache/hadoop/blob/trunk/BUILDING.txt)(Need match your Hadoop version)
to recompile the native libraries like `libhdfs` and others, and completely replace the files in `${HADOOP_HOME}/lib/native`.

### Configuration

| Configuration item              | Description                                                                                                                                                                                                                                                                                                                                                            | Default value                                                        | Required                          |
|---------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------|-----------------------------------|
| `server_uri`                    | The Gravitino server uri, e.g. `http://localhost:8090`.                                                                                                                                                                                                                                                                                                                | (none)                                                               | Yes                               |
| `metalake_name`                 | The metalake name which the fileset belongs to.                                                                                                                                                                                                                                                                                                                        | (none)                                                               | Yes                               |
| `cache_size`                    | The cache capacity of the Gravitino Virtual File System.                                                                                                                                                                                                                                                                                                               | `20`                                                                 | No                                |
| `cache_expired_time`            | The value of time that the cache expires after accessing in the Gravitino Virtual File System. The value is in `seconds`.                                                                                                                                                                                                                                              | `3600`                                                               | No                                |
| `auth_type`                     | The auth type the Gravitino client uses with the Gravitino Virtual File System. Supports `simple`, `basic`, and `oauth2`.                                                                                                                                                                                                                                              | `simple`                                                             | No                                |
| `basic_username`                | The username for the Gravitino client when using `basic` auth type with the local user store.                                                                                                                                                                                                                                                                          | (none)                                                               | Yes if you use `basic` auth type  |
| `basic_password`                | The password for the Gravitino client when using `basic` auth type with the local user store.                                                                                                                                                                                                                                                                          | (none)                                                               | Yes if you use `basic` auth type  |
| `oauth2_server_uri`             | The auth server URI for the Gravitino client when using `oauth2` auth type.                                                                                                                                                                                                                                                                                            | (none)                                                               | Yes if you use `oauth2` auth type |
| `oauth2_credential`             | The auth credential for the Gravitino client when using `oauth2` auth type.                                                                                                                                                                                                                                                                                            | (none)                                                               | Yes if you use `oauth2` auth type |
| `oauth2_path`                   | The auth server path for the Gravitino client when using `oauth2` auth type. Please remove the first slash `/` from the path, for example `oauth/token`.                                                                                                                                                                                                               | (none)                                                               | Yes if you use `oauth2` auth type |
| `oauth2_scope`                  | The auth scope for the Gravitino client when using `oauth2` auth type with the Gravitino Virtual File System.                                                                                                                                                                                                                                                          | (none)                                                               | Yes if you use `oauth2` auth type |
| `credential_expiration_ratio`   | The ratio of expiration time for credential from Gravitino. This is used in the cases where Gravitino Fileset catalogs have enable credential vending. if the expiration time of credential fetched from Gravitino is 1 hour, GVFS client will try to refresh the credential in 1 * 0.9 = 0.5 hour.                                                                    | 0.5                                                                  | No                                |
| `current_location_name`         | The configuration used to select the location of the fileset. If this configuration is not set, the value of environment variable configured by `current_location_name_env_var` will be checked. If neither is set, the value of fileset property `default-location-name` will be used as the location name.                                                           | the value of fileset property `default-location-name`                | No                                |
| `current_location_name_env_var` | The environment variable name to get the current location name.                                                                                                                                                                                                                                                                                                        | `CURRENT_LOCATION_NAME`                                              | No                                |
| `operations_class`              | The operations class to provide the FS operations for the Gravitino Virtual File System. Users can extends `BaseGVFSOperations` to implement their own operations and configure the class name in this conf to use custom FS operations.                                                                                                                               | `gravitino.filesystem.gvfs_default_operations.DefaultGVFSOperations` | No                                |
| `hook_class`                    | The hook class to inject into the Gravitino Virtual File System. Users can implement their own `GravitinoVirtualFileSystemHook` and configure the class name in this conf to inject custom code.                                                                                                                                                                       | `gravitino.filesystem.gvfs_hook.NoOpHook`                            | No                                |
| `client_request_header_`        | The configuration key prefix for the Gravitino client request header. You can set the request header for the Gravitino client.                                                                                                                                                                                                                                         | (none)                                                               | No                                |
| `enable_credential_vending`     | Whether to enable credential vending for the Gravitino Virtual File System.                                                                                                                                                                                                                                                                                            | `false`                                                              | No                                |
| `gvfs_gravitino_client_`        | The configuration key prefix for the Gravitino client. You can set the config for the Gravitino client.                                                                                                                                                                                                                                                                | (none)                                                               | No                                |
| `enable_fileset_metadata_cache` | Whether to cache the fileset, fileset schema or fileset catalog metadata in the Gravitino Virtual File System. Note that this cache causes a side effect: while an entry is cached, the client does not see changes to the fileset, its schema or its catalog, including their properties. Secrets are still fetched for every operation.                                                                                                                             | `false`                                                              | No                                |
| `auto_create_location`          | The configuration key for whether to enable auto-creation of fileset location when the server-side filesystem ops are disabled and the location does not exist.                                                                                                                                                                                                        | `true`                                                               | No                                |
| `fs_path_config_<name>`         | Defines a logical location entry. Set `fs_path_config_<name>` to the real base URI (for example, `hdfs://cluster1/`). Any key that starts with the same prefix (such as `fs_path_config_<name>_config.resource`) is treated as a location-scoped property and will be forwarded to the underlying filesystem client. Note: location names must not contain (`.`, `_`). | (none)                                                               | No                                |

To configure the Gravitino client, use properties prefixed with `gvfs_gravitino_client_`. These properties will be passed to the Gravitino client after removing the `gvfs_` prefix.
The built-in GVFS rejects `gvfs_gravitino_client_connection_pool_size` because cached
filesystems share a client without an explicit shutdown hook. To reuse connections for
Fileset API calls, create and close a [Python client](./how-to-use-gravitino-client.md#reuse-python-http-connections) directly.

**Example:** Setting `gvfs_gravitino_client_request_timeout` is equivalent to setting `gravitino_client_request_timeout` for the Gravitino client.

**Note:** Invalid configuration properties will result in exceptions. Please see [Gravitino Python client configurations](./how-to-use-gravitino-client.md#python-client-configuration) for more support client configuration.

:::note
When users work with a multi-cluster fileset catalog, they can configure separate sets of properties for the base paths
of the different clusters, using the `fs_path_config_<name>` properties described above.

For example, a complex catalog structure might look like this:

```text
catalog1 -> hdfs://cluster1/catalog1
    schema1 -> hdfs://cluster1/catalog1/schema1
        fileset1 -> hdfs://cluster1/catalog1/schema1/fileset1
        fileset2 -> hdfs://cluster1/catalog1/schema1/fileset2
    schema2 -> hdfs://cluster2/tmp/schema2
        fileset3 -> hdfs://cluster2/tmp/schema2/fsd
        fileset4 -> hdfs://cluster3/customers
```

In this case, users can configure different client properties for each base path:

```python
options = {
    "server_uri": "http://localhost:8090",
    "metalake_name": "test",
    "fs_path_config_cluster1": "hdfs://cluster1/",
    "fs_path_config_cluster1_config.resource": "/etc/core-site.xml,/etc/hdfs-site.xml",
    "fs_path_config_cluster2": "hdfs://cluster2/",
    "fs_path_config_cluster2_config.resource": "/etc/fs2/core-site.xml,/etc/fs2/hdfs-site.xml",
    "fs_path_config_cluster3": "hdfs://cluster3/",
    "fs_path_config_cluster3_config.resource": "/etc/fs3/core-site.xml,/etc/fs3/hdfs-site.xml",
}
```

The plain `fs_path_config_<name>` entry specifies the base path of the filesystem. Any additional key under the same prefix (`fs_path_config_<name>_<config_key>`) is treated as a location-scoped configuration (for example, `config.resource` for HDFS) and is forwarded directly to the underlying filesystem client.
:::

#### Configurations for Cloud Storage Filesets

A fileset backed by cloud storage needs the credential properties of that backend, spelled with
underscores rather than hyphens. See
[Amazon S3](./fileset-catalog-with-s3.md#amazon-s3-properties),
[Google Cloud Storage](./fileset-catalog-with-gcs.md#google-cloud-storage-properties),
[Azure Data Lake Storage](./fileset-catalog-with-adls.md#azure-data-lake-storage-properties),
[Alibaba Cloud OSS](./fileset-catalog-with-oss.md#alibaba-cloud-oss-properties) and
[Tencent Cloud COS](./fileset-catalog-with-cos.md#tencent-cloud-cos-properties) for the property
names and a runnable example for each backend.

:::note
Gravitino python client does not support [customized file systems](fileset-catalog.md#implement-a-custom-hcfs-file-system-fileset) defined by users due to the limit of `fsspec` library.
:::

### Examples

:::note
For fileset with multiple locations, you can specify which location to access using one of these methods (in priority order):
1. Set the `current_location_name` configuration property
2. Export the environment variable `CURRENT_LOCATION_NAME`
3. If neither is specified, the system will use the value of `default-location-name` from the fileset properties
:::

1. Install the Gravitino Python client with the extra for your storage backend using
   [pip](https://pip.pypa.io/en/stable/installation/). The base installation provides only the
   metadata client and does not install GVFS dependencies. The following HDFS example requires
   the `hdfs` extra:

    ```shell
    pip install "apache-gravitino[hdfs]"
    ```

   For local `file://` paths, use `apache-gravitino[gvfs]`. For cloud storage, choose
   `apache-gravitino[s3]`, `apache-gravitino[gcs]`, `apache-gravitino[oss]`, or
   `apache-gravitino[azure]` for the corresponding backend. Each backend extra includes the shared
   GVFS dependencies. Use `apache-gravitino[storage]` to install all supported GVFS backends.

2. Configuring the Hadoop environment.
   You should ensure that the Python client has Kerberos authentication information and
   configure Hadoop environments in the system environment:

    ```shell
    # kinit kerberos
    kinit -kt /tmp/xxx.keytab xxx@HADOOP.COM
    # Or you can configure kerberos information in the Hadoop `core-site.xml` file
    <property>
      <name>hadoop.security.authentication</name>
      <value>kerberos</value>
    </property>

    <property>
      <name>hadoop.client.kerberos.principal</name>
      <value>xxx@HADOOP.COM</value>
    </property>

    <property>
      <name>hadoop.client.keytab.file</name>
      <value>/tmp/xxx.keytab</value>
    </property>

   <!-- Optional, if you want to access a specific location -->
   <property>
      <name>fs.gravitino.current.location.name</name>
      <value>location-name</value>
   </property>

    # Configure Hadoop env in Linux
    export HADOOP_HOME=${YOUR_HADOOP_PATH}
    export HADOOP_CONF_DIR=${YOUR_HADOOP_PATH}/etc/hadoop
    export CLASSPATH=`$HADOOP_HOME/bin/hdfs classpath --glob`
    ```

#### Via Fsspec-style Interface

Use the fsspec-style interface to perform operations on the fileset files.

For example:

```python
from gravitino import gvfs

# init the gvfs
fs = gvfs.GravitinoVirtualFileSystem(
   server_uri="http://localhost:8090",
   metalake_name="test_metalake",
   # set the location name if you want to access a specific location
   options={"current_location_name": "the_location_name"})

# list file infos under the fileset
fs.ls(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir")

# get file info under the fileset
fs.info(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test.parquet")

# check a file or a directory whether exists
fs.exists(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir")

# write something into a file
with fs.open(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test.txt", mode="wb") as output_stream:
    output_stream.write(b"hello world")

# append something into a file
with fs.open(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test.txt", mode="ab") as append_stream:
    append_stream.write(b"hello world")

# read something from a file
with fs.open(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test.txt", mode="rb") as input_stream:
    input_stream.read()

# copy a file
fs.cp_file(path1="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test.txt",
           path2="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test-1.txt")

# delete a file
fs.rm_file(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/ttt/test-1.txt")

# two methods to create a directory
fs.makedirs(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir_2")

fs.mkdir(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir_3")

# delete a file or a directory recursively
fs.rm(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir_2", recursive=True)

# delete a directory
fs.rmdir(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir_2")

# move a file or a directory
fs.mv(path1="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test-1.txt",
      path2="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/sub_dir/test-2.txt")

# get the content of a file
fs.cat_file(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test-1.txt")

# copy a remote file to local
fs.get_file(rpath="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test-1.txt",
            lpath="/tmp/local-file-1.txt")
```

#### Integrate with Third-party Python Libraries

Perform operations on the files or directories managed by fileset
integrating with some Third-party Python libraries which support fsspec compatible filesystems.

For example:
1. Integrating with [Pandas](https://pandas.pydata.org/docs/reference/io.html)(2.0.3).

```python
from gravitino import gvfs
import pandas as pd

data = pd.DataFrame({'Name': ['A', 'B', 'C', 'D'], 'ID': [20, 21, 19, 18]})
storage_options = {'server_uri': 'http://localhost:8090', 'metalake_name': 'test_metalake'}
# save data to a parquet file under the fileset
data.to_parquet('gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.parquet', storage_options=storage_options)

# read data from a parquet file under the fileset
ds = pd.read_parquet(path="gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.parquet",
                     storage_options=storage_options)
print(ds)

# save data to a csv file under the fileset
data.to_csv('gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.csv', storage_options=storage_options)

# save data from a csv file under the fileset
df = pd.read_csv('gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.csv', storage_options=storage_options)
print(df)
```

2. Integrating with [PyArrow](https://arrow.apache.org/docs/python/filesystems.html)(15.0.2).

```python
from gravitino import gvfs
import pyarrow.dataset as dt
import pyarrow.parquet as pq

fs = gvfs.GravitinoVirtualFileSystem(
    server_uri="http://localhost:8090",
    metalake_name="test_metalake",
    # set the location name if you want to access a specific location
    options={"current_location_name": "the_location_name"}
)

# read a parquet file as arrow dataset
arrow_dataset = dt.dataset("gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.parquet", filesystem=fs)

# read a parquet file as arrow parquet table
arrow_table = pq.read_table("gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.parquet", filesystem=fs)
```

3. Integrating with [Ray](https://docs.ray.io/en/latest/data/loading-data.html#loading-data)(2.10.0).

```python
from gravitino import gvfs
import ray

fs = gvfs.GravitinoVirtualFileSystem(
    server_uri="http://localhost:8090",
    metalake_name="test_metalake",
    # set the location name if you want to access a specific location
    options={"current_location_name": "the_location_name"},
)

# read a parquet file as ray dataset
ds = ray.data.read_parquet("gvfs://fileset/fileset_catalog/tmp/tmp_fileset/test.parquet",fs)
```

4. Integrating with [LlamaIndex](https://docs.llamaindex.ai/en/stable/module_guides/loading/simpledirectoryreader/#support-for-external-filesystems)(0.10.40).

```python
from gravitino import gvfs
from llama_index.core import SimpleDirectoryReader

fs = gvfs.GravitinoVirtualFileSystem(
   server_uri=server_uri,
   metalake_name=metalake_name,
   # set the location name if you want to access a specific location
   options={"current_location_name": "the_location_name"},
)

# read all document files like csv files under the fileset sub dir
reader = SimpleDirectoryReader(
    input_dir='fileset/fileset_catalog/tmp/tmp_fileset/sub_dir',
    fs=fs,
    recursive=True,  # recursively searches all subdirectories
)
documents = reader.load_data()
print(documents)
```

### Authentication

Gravitino Virtual File System in Python supports three kinds of authentication types to access Gravitino server: `simple`, `basic`, and `oauth2`.

The type of `simple` is the default authentication type in Gravitino Virtual File System in Python.

#### `simple` Authentication

First, make sure that your Gravitino server is also configured to use the `simple` authentication mode.

Then, you can configure the authentication like this:

```python
from gravitino import gvfs

options = {"auth_type": "simple"}
fs = gvfs.GravitinoVirtualFileSystem(server_uri="http://localhost:8090", metalake_name="test_metalake", options=options)
print(fs.ls("gvfs://fileset/fileset_catalog/tmp/test_fileset"))
```

#### `basic` Authentication

First, make sure that your Gravitino server is also configured to use the `basic` authentication mode.
See [How to authenticate](security/how-to-authenticate.md#basic-mode) for server-side setup.

Then, you can configure the authentication like this:

```python
from gravitino import gvfs
from gravitino.filesystem.gvfs_config import GVFSConfig

options = {
    GVFSConfig.AUTH_TYPE: GVFSConfig.BASIC_AUTH_TYPE,
    GVFSConfig.BASIC_USERNAME: "admin",
    GVFSConfig.BASIC_PASSWORD: "YourSecureGravitinoPassword",
}
fs = gvfs.GravitinoVirtualFileSystem(server_uri="http://localhost:8090", metalake_name="test_metalake", options=options)
print(fs.ls("gvfs://fileset/fileset_catalog/tmp/test_fileset"))
```

#### `OAuth` Authentication

First, make sure that your Gravitino server is also configured to use the `oauth2` authentication mode,
and you have an OAuth server to fetch the token: [Security](security/how-to-authenticate.md).

Then, you can configure the authentication like this:

```python
from gravitino import gvfs

options = {
    GVFSConfig.AUTH_TYPE: GVFSConfig.OAUTH2_AUTH_TYPE,
    GVFSConfig.OAUTH2_SERVER_URI: "http://127.0.0.1:1082",
    GVFSConfig.OAUTH2_CREDENTIAL: "xx:xx",
    GVFSConfig.OAUTH2_SCOPE: "test",
    GVFSConfig.OAUTH2_PATH: "token/test",
}
fs = gvfs.GravitinoVirtualFileSystem(server_uri="http://localhost:8090", metalake_name="test_metalake", options=options)
print(fs.ls("gvfs://fileset/fileset_catalog/tmp/test_fileset"))
```
