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
description = "iceberg-rest-service"

plugins {
  `maven-publish`
  id("java")
  id("idea")
}

val scalaVersion: String = project.properties["scalaVersion"] as? String ?: extra["defaultScalaVersion"].toString()
val sparkVersion: String = libs.versions.spark35.get()
val sparkMajorVersion: String = sparkVersion.substringBeforeLast(".")
val icebergVersion: String = libs.versions.iceberg.get()
val scalaCollectionCompatVersion: String = libs.versions.scala.collection.compat.get()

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

// Spark 3.5 uses ANTLR 4.9.3, while the CEL compiler in Google CAB requires 4.13.2.
// Run tests with the GCP bundle, which relocates CEL and its ANTLR runtime together.
configurations.testRuntimeClasspath {
  exclude(group = "org.apache.gravitino", module = "gcp")
  exclude(group = "com.google.auth", module = "google-auth-library-cab-token-generator")
}

val gcpBundleForTests by configurations.creating {
  isCanBeConsumed = false
  isTransitive = false
}

val filterGcpBundleForTests by tasks.registering(Zip::class) {
  // The Hadoop GCS connector bundles older versions of both the Storage API and the Google
  // API client. Use the matching versions supplied by Iceberg's GCP bundle in these tests.
  val legacyGcsPackages = listOf("com/google/api/services/storage/**", "com/google/api/client/googleapis/**")
  inputs.property("legacyGcsPackages", legacyGcsPackages)
  dependsOn(gcpBundleForTests)
  from({ zipTree(gcpBundleForTests.singleFile) }) {
    exclude(legacyGcsPackages)
  }
  isZip64 = true
  archiveFileName.set("gcp-bundle-for-tests.jar")
  destinationDirectory.set(layout.buildDirectory.dir("test-runtime"))
}

dependencies {
  jacksonBom(platform(libs.jackson.bom))
  implementation(project(":api"))
  implementation(project(":bundles:aliyun"))
  implementation(project(":bundles:aws"))
  implementation(project(":bundles:azure"))
  implementation(project(":bundles:gcp"))
  implementation(project(":catalogs:catalog-common"))
  implementation(project(":clients:client-java"))
  implementation(project(":core")) {
    exclude("*")
  }
  implementation(project(":common")) {
    exclude("*")
  }
  implementation(project(":iceberg:iceberg-common"))
  implementation(project(":server-common")) {
    exclude("*")
  }
  implementation(libs.bundles.iceberg)
  implementation(libs.iceberg.common)
  implementation(libs.bundles.jetty)
  implementation(libs.bundles.jersey)
  implementation(libs.bundles.jwt)
  implementation(libs.bundles.log4j)
  implementation(libs.bundles.metrics)
  implementation(libs.bundles.prometheus)
  implementation(libs.caffeine)
  implementation(libs.cglib) {
    // The version of build-in asm is 7.1, which is not compatible with Java 17 well
    exclude("org.ow2.asm")
  }
  implementation(libs.commons.dbcp2)
  implementation(libs.commons.lang3)
  implementation(libs.concurrent.trees)
  implementation(libs.google.auth.cab)
  implementation(libs.guava)
  implementation(libs.jackson.annotations)
  implementation(libs.jackson.databind)
  implementation(libs.jackson.datatype.jdk8)
  implementation(libs.jackson.datatype.jsr310)
  implementation(libs.jcasbin) {
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-databind")
  }
  implementation(libs.metrics.jersey2)
  implementation(libs.mybatis)
  implementation(libs.ognl)

  annotationProcessor(libs.lombok)
  compileOnly(libs.lombok)

  testImplementation(project(":bundles:iceberg-aliyun-bundle"))
  testImplementation(project(":bundles:iceberg-aws-bundle"))
  testImplementation(project(":bundles:iceberg-gcp-bundle"))
  testImplementation(project(":bundles:iceberg-azure-bundle"))
  testImplementation(project(":core", "testArtifacts"))
  testImplementation(project(":integration-test-common", "testArtifacts"))
  testImplementation(project(":server-common", "testArtifacts"))
  testImplementation(project(":server"))

  testImplementation("org.scala-lang.modules:scala-collection-compat_$scalaVersion:$scalaCollectionCompatVersion")
  testImplementation("org.apache.iceberg:iceberg-spark-runtime-${sparkMajorVersion}_$scalaVersion:$icebergVersion")
  testImplementation("org.apache.spark:spark-sql_$scalaVersion:$sparkVersion") {
    exclude("org.apache.avro")
    exclude("org.apache.hadoop")
    exclude("org.apache.zookeeper")
    exclude("io.dropwizard.metrics")
    exclude("org.rocksdb")
  }

  testImplementation(libs.awaitility)
  testImplementation(libs.javax.ws.rs.api)
  // At runtime use the SDK supplied by iceberg-aws-bundle, keeping its S3 and STS versions aligned.
  testCompileOnly(libs.aws.s3)
  testImplementation(libs.h2db)
  testImplementation(libs.mysql.driver)
  testImplementation(libs.postgresql.driver)
  testImplementation(libs.jersey.test.framework.core) {
    exclude(group = "org.junit.jupiter")
  }
  testImplementation(libs.jersey.test.framework.provider.jetty) {
    exclude(group = "org.junit.jupiter")
  }
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.junit.jupiter.params)
  testImplementation(libs.mockito.core)
  testImplementation(libs.mockito.inline)
  testImplementation(libs.mysql.driver)
  testImplementation(libs.postgresql.driver)
  testImplementation(libs.sqlite.jdbc)
  testImplementation(libs.slf4j.api)
  testImplementation(libs.testcontainers)
  testImplementation(libs.cglib) {
    // The version of build-in asm is 7.1, which is not compatible with Java 17 well
    exclude("org.ow2.asm")
  }
  testImplementation(libs.asm)
  testImplementation(libs.testcontainers.postgresql)

  // Add Hadoop 3.3+ dependencies since Spark's Hadoop is excluded
  // Required for Iceberg 1.10+ which uses newer Hadoop APIs like FileSystem.openFile()
  testImplementation(libs.hadoop3.client.api)
  testImplementation(libs.hadoop3.client.runtime)

  gcpBundleForTests(project(":bundles:gcp-bundle", configuration = "shadow"))
  testRuntimeOnly(files(filterGcpBundleForTests))
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks {
  val copyDepends by registering(Copy::class) {
    from(configurations.runtimeClasspath)
    into("build/libs")
  }
  jar {
    finalizedBy(copyDepends)
  }

  register("copyLibs", Copy::class) {
    dependsOn(copyDepends, "build")
    from("build/libs")
    into("$rootDir/distribution/package/iceberg-rest-server/libs")
  }

  register("copyLibsToStandalonePackage", Copy::class) {
    dependsOn(copyDepends, "build")
    from("build/libs")
    into("$rootDir/distribution/gravitino-iceberg-rest-server/libs")
  }

  register("copyConfigs", Copy::class) {
    from("src/main/resources")
    into("$rootDir/distribution/package/iceberg-rest-server/conf")

    include("core-site.xml.template")
    include("hdfs-site.xml.template")

    rename { original ->
      if (original.endsWith(".template")) {
        original.replace(".template", "")
      } else {
        original
      }
    }

    fileMode = 0b111101101
  }

  register("copyConfigsToStandalonePackage", Copy::class) {
    from("src/main/resources")
    into("$rootDir/distribution/gravitino-iceberg-rest-server/conf")

    include("core-site.xml.template")
    include("hdfs-site.xml.template")

    rename { original ->
      if (original.endsWith(".template")) {
        original.replace(".template", "")
      } else {
        original
      }
    }

    fileMode = 0b111101101
  }

  register("copyLibAndConfigs", Copy::class) {
    dependsOn("copyLibs", "copyConfigs")
  }

  register("copyLibAndConfigsToStandalonePackage", Copy::class) {
    dependsOn("copyLibsToStandalonePackage", "copyConfigsToStandalonePackage")
  }
}

// Share the authorization IT harness with the experimental service module.
val testJar by tasks.registering(Jar::class) {
  archiveClassifier.set("tests")
  // Shared test resources must not inherit the production JAR's logging/resource exclusions.
  setExcludes(emptyList())
  from(sourceSets.test.get().output)
}

configurations.create("testArtifacts") {
  isCanBeResolved = false
}

artifacts {
  add("testArtifacts", testJar)
}

// Retain the existing CI entry point while the experimental module owns the tests and runtime.
tasks.register("experimentalTest") {
  description = "Runs experimental Iceberg REST integration tests"
  group = "verification"
  dependsOn(":iceberg:iceberg-rest-server-experiment:experimentalTest")
}

tasks.test {
  val skipITs = project.hasProperty("skipITs")
  if (skipITs) {
    // Exclude integration tests
    exclude("**/integration/test/**")
  } else {
    dependsOn(
      tasks.jar,
      ":catalogs:catalog-lakehouse-iceberg:jar"
    )
  }
}

tasks.clean {
  delete("spark-warehouse")
}

tasks.getByName("generateMetadataFileForMavenJavaPublication") {
  dependsOn("copyDepends")
}
