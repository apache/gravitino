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
description = "iceberg-common"

plugins {
  `maven-publish`
  id("java")
  id("idea")
}

// hadoop-hdfs is a 6 MB jar of HDFS server classes. The HDFS client classes are in
// hadoop-client-api, so only its hdfs-default.xml (the defaults HdfsConfiguration loads) is packaged,
// inside this module's jar.
val hdfsDefaults: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = true
  isTransitive = false
}

// Keeps the Jackson artifacts brought in by Iceberg on the Jackson version of the catalog. The BOM
// sits in a dedicated configuration so that it only applies to this module and is not exported to
// the modules that depend on it.
val jacksonBom: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = false
}
listOf(
  "compileClasspath",
  "runtimeClasspath",
  "testCompileClasspath",
  "testRuntimeClasspath"
).forEach {
  configurations.named(it) { extendsFrom(jacksonBom) }
}
dependencies {
  jacksonBom(platform(libs.jackson.bom))
  // Force upgrade for outdated transitive libthrift pulled by Hive Metastore
  constraints {
    implementation(libs.thrift)
  }
  // Raise the xnio-api pulled in by kerb-admin (3.8.8.Final) to the version in the catalog.
  constraints {
    implementation(libs.xnio.api)
  }
  // Raise the nimbus-jose-jwt pulled in by kerb-simplekdc (9.30.1) to the version in the catalog,
  // which is the one already used by the server.
  constraints {
    implementation(libs.nimbus.jose.jwt)
  }

  implementation(project(":api"))
  implementation(project(":catalogs:catalog-common"))
  implementation(project(":catalogs:hadoop-auth")) {
    exclude("*")
  }
  implementation(project(":catalogs:hadoop-common")) {
    exclude("*")
  }
  implementation(project(":core")) {
    exclude("*")
  }
  implementation(project(":common")) {
    exclude("*")
  }
  implementation(libs.bundles.iceberg)
  implementation(libs.bundles.log4j)
  implementation(libs.bundles.kerby) {
    exclude("org.jline")
  }
  implementation(libs.caffeine)
  implementation(libs.cglib) {
    // The version of build-in asm is 7.1, which is not compatible with Java 17 well
    exclude("org.ow2.asm")
  }
  implementation(libs.asm)
  // Create cglib proxies without running the wrapped class constructors
  implementation(libs.objenesis)
  implementation(libs.commons.lang3)
  implementation(libs.guava)
  implementation(libs.iceberg.aliyun)
  implementation(libs.iceberg.aws)
  implementation(libs.iceberg.azure)
  implementation(libs.iceberg.hive.metastore)
  implementation(libs.iceberg.gcp)
  // Load gcs-service-account-file into Iceberg GCSFileIO properties (gcs.oauth2.token).
  implementation(libs.google.auth.iceberg.http)
  // Upgrade to Hadoop 3.3+ for Iceberg 1.10 compatibility
  // Iceberg 1.10 requires Hadoop 3.3+ APIs like FileSystem.openFile() and FsTracer.get()
  implementation(libs.hadoop3.client.api)
  implementation(libs.hadoop3.client.runtime)
  // Only hdfs-default.xml is needed from hadoop-hdfs, see the jar task below.
  hdfsDefaults(libs.hadoop3.hdfs)
  implementation(libs.hive2.metastore) {
    exclude("co.cask.tephra")
    exclude("com.github.spotbugs")
    exclude("com.google.code.findbugs", "jsr305")
    exclude("com.sun.jersey")
    exclude("com.tdunning", "json")
    exclude("com.zaxxer", "HikariCP")
    exclude("com.github.joshelser")
    exclude("io.dropwizard.metrics")
    exclude("javax.servlet")
    exclude("javax.transaction", "transaction-api")
    exclude("jline")
    exclude("org.apache.ant")
    exclude("org.apache.avro", "avro")
    exclude("org.apache.curator")
    exclude("org.apache.derby")
    exclude("org.apache.hbase")
    exclude("org.apache.hive", "hive-service-rpc")
    exclude("org.apache.hadoop")
    exclude("org.apache.hadoop", "hadoop-yarn-api")
    exclude("org.apache.hadoop", "hadoop-yarn-server-applicationhistoryservice")
    exclude("org.apache.hadoop", "hadoop-yarn-server-common")
    exclude("org.apache.hadoop", "hadoop-yarn-server-resourcemanager")
    exclude("org.apache.hadoop", "hadoop-yarn-server-web-proxy")
    exclude("org.apache.logging.log4j")
    exclude("org.apache.parquet", "parquet-hadoop-bundle")
    exclude("org.apache.orc")
    exclude("org.apache.zookeeper")
    exclude("org.datanucleus")
    exclude("org.eclipse.jetty.aggregate", "jetty-all")
    exclude("org.eclipse.jetty.orbit", "javax.servlet")
    exclude("org.mortbay.jetty")
    exclude("org.pentaho") // missing dependency
    exclude("org.slf4j", "slf4j-log4j12")
  }

  annotationProcessor(libs.lombok)
  compileOnly(libs.lombok)
  compileOnly(libs.azure.identity)

  testImplementation(project(":server-common"))
  testImplementation(libs.azure.identity)
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.junit.jupiter.params)
  testImplementation(libs.mockito.core)
  testImplementation(libs.sqlite.jdbc)

  testRuntimeOnly(libs.hadoop3.hdfs) {
    exclude("*")
  }
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks.jar {
  from({ hdfsDefaults.map { zipTree(it) } }) {
    include("hdfs-default.xml")
  }
}
