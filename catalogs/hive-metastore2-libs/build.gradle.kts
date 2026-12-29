/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import org.gradle.api.publish.maven.tasks.PublishToMavenLocal
import org.gradle.api.publish.maven.tasks.PublishToMavenRepository

plugins {
  id("java")
  id("idea")
}

// Note: exclusion lists here are intentionally kept in sync with hive-metastore3-libs/build.gradle.kts.
// Guava and Logback are excluded because they are provided by the Gravitino runtime classpath.

// Keeps the Jackson artifacts pulled in by hadoop-mapreduce-client-core (via hadoop-yarn-common)
// on the Jackson version of the catalog, and the Netty artifacts pulled in by hadoop-common and the
// Hive metastore client on the single Netty version of the catalog. The BOMs sit in dedicated
// configurations so that they only apply to this module and are not exported to the modules that
// depend on it.
val jacksonBom: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = false
}
val nettyBom: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = false
}
listOf(
  "compileClasspath",
  "runtimeClasspath",
  "testCompileClasspath",
  "testRuntimeClasspath"
).forEach {
  configurations.named(it) { extendsFrom(jacksonBom, nettyBom) }
}

dependencies {
  jacksonBom(platform(libs.jackson.bom))
  nettyBom(platform(libs.netty.bom))
  // Only needed to compile HiveShimV2 against the shared HiveShim base class; compileOnly keeps
  // hive-metastore-common's own classes out of the shaded runtime jar produced by copyDepends.
  compileOnly(project(":catalogs:hive-metastore-common"))

  // Force upgrades for outdated transitive dependencies pulled by Hive Metastore
  constraints {
    implementation(libs.thrift)
    implementation(libs.snappy.java)
    implementation(libs.commons.beanutils)
    implementation(libs.woodstox.core)
    // Not a new dependency: hadoop-common, hadoop-auth, Curator and the Hive shims already bring
    // ZooKeeper transitively, resolved to 3.6.3 (end of life). Gravitino does not use ZooKeeper; only
    // Hadoop/Hive code paths that Gravitino does not call (HA failover, ZooKeeper token stores and
    // discovery) reference it. This constraint only upgrades the version that is shipped.
    implementation(libs.zookeeper)
    implementation(libs.zookeeper.jute)
  }

  implementation(libs.hadoop3.common) {
    exclude(group = "ch.qos.logback")
    exclude(group = "ch.qos.reload4j")
    exclude(group = "com.fasterxml.jackson.core")
    exclude(group = "com.github.pjfanning", module = "jersey-json")
    exclude(group = "com.github.spotbugs")
    exclude(group = "com.google.code.findbugs")
    exclude(group = "com.google.guava")
    exclude(group = "com.sun.jersey")
    exclude(group = "log4j")
    exclude(group = "net.java.dev.jets3t")
    exclude(group = "org.apache.avro")
    exclude(group = "org.apache.logging.log4j")
    // hadoop-common 3.4 declares these, Hadoop 3.3 did not bring them. No Hadoop class on the
    // metastore client path uses them.
    exclude(group = "org.bouncycastle", module = "bcprov-jdk18on")
    exclude(group = "org.codehaus.jettison", module = "jettison")
    exclude(group = "org.eclipse.jetty")
    exclude(group = "org.eclipse.jetty.aggregate", module = "jetty-all")
    exclude(group = "org.eclipse.jetty.orbit", module = "javax.servlet")
    exclude(group = "org.slf4j")
  }
  implementation(libs.hadoop3.mapreduce.client.core) {
    exclude(group = "ch.qos.logback")
    exclude(group = "ch.qos.reload4j")
    exclude(group = "com.github.pjfanning", module = "jersey-json")
    exclude(group = "com.github.spotbugs")
    exclude(group = "com.google.code.findbugs")
    exclude(group = "com.google.guava")
    exclude(group = "com.sun.jersey")
    // hadoop-mapreduce-client-core 3.4 brings netty-all and the netty modules, which are not needed.
    exclude(group = "io.netty")
    exclude(group = "log4j")
    exclude(group = "org.apache.avro")
    exclude(group = "org.apache.logging.log4j")
    exclude(group = "org.eclipse.jetty")
    exclude(group = "org.slf4j")
  }
  implementation(libs.hive2.metastore) {
    exclude(group = "ant")
    exclude(group = "ch.qos.logback")
    exclude(group = "co.cask.tephra")
    exclude(group = "com.fasterxml.jackson.core")
    exclude(group = "com.github.joshelser")
    exclude(group = "com.github.spotbugs")
    exclude(group = "com.google.code.findbugs")
    exclude(group = "com.google.guava")
    exclude(group = "log4j")
    exclude(group = "com.tdunning", module = "json")
    exclude(group = "com.zaxxer", module = "HikariCP")
    exclude(group = "io.dropwizard.metrics")
    exclude(group = "javax.transaction", module = "transaction-api")
    exclude(group = "junit")
    exclude(group = "org.apache.ant")
    exclude(group = "org.apache.avro")
    exclude(group = "org.apache.derby")
    exclude(group = "org.apache.hadoop", module = "hadoop-yarn-server-resourcemanager")
    exclude(group = "org.apache.hbase")
    exclude(group = "org.apache.logging.log4j")
    exclude(group = "org.apache.parquet", module = "parquet-hadoop-bundle")
    exclude(group = "org.datanucleus")
    exclude(group = "org.eclipse.jetty.aggregate", module = "jetty-all")
    exclude(group = "org.eclipse.jetty.orbit", module = "javax.servlet")
    exclude(group = "org.openjdk.jol")
    exclude(group = "org.slf4j")
    exclude(group = "tomcat", module = "jasper-compiler")
    exclude(group = "tomcat", module = "jasper-runtime")
  }
}

tasks {
  // HiveClientClassLoader loads every jar under build/libs in tests, so this directory must hold
  // exactly the current runtime dependencies. Sync removes jars left by earlier builds (for example
  // an older Netty after a version upgrade), and the module's own jar written by the jar task
  // (the Hive shim) is preserved.
  val copyDepends by registering(Sync::class) {
    from(configurations.runtimeClasspath)
    into("build/libs")
    preserve {
      include(named<Jar>("jar").get().archiveFileName.get())
    }
  }
  jar {
    finalizedBy(copyDepends)
  }

  register("copyLibs", Copy::class) {
    dependsOn(copyDepends, "build")
    from("build/libs")
    into("$rootDir/distribution/package/catalogs/hive/libs/hive-metastore2-libs")
  }
}

// build/libs only stages the runtime jars (see copyDepends). The source and Javadoc archives are
// never loaded or shipped, so keep them out of it: copyDepends would otherwise delete them, and
// HiveClientClassLoader and copyLibs would treat them as runtime jars.
tasks.withType<Jar>().configureEach {
  if (name == "sourcesJar" || name == "javadocJar") {
    destinationDirectory.set(layout.buildDirectory.dir("auxiliary-libs"))
  }
}
tasks.withType<PublishToMavenLocal>().configureEach { enabled = false }
tasks.withType<PublishToMavenRepository>().configureEach { enabled = false }
