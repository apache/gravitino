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
import com.diffplug.gradle.spotless.SpotlessExtension

plugins {
  `maven-publish`
  id("java")
  id("scala")
  id("idea")
  alias(libs.plugins.shadow)
}

repositories {
  mavenCentral()
}

// Spark 4 is Scala 2.13 only.
val scalaVersion: String = "2.13"
val sparkVersion: String = libs.versions.spark40.get()
val sparkMajorVersion: String = sparkVersion.substringBeforeLast(".")
val paimonSpark = "org.apache.paimon:paimon-spark-${sparkMajorVersion}_$scalaVersion:${libs.versions.paimon4spark40.get()}"
val icebergVersion: String = libs.versions.iceberg4spark40.get()
val kyuubiVersion: String = libs.versions.kyuubi4spark.get()
val scalaCollectionCompatVersion: String = libs.versions.scala.collection.compat.get()
val jerseyVersion: String = libs.versions.jersey.get()
val javaxWsRsVersion: String = libs.versions.javax.ws.rs.api.get()
// The HK2 line that Jersey 2.x is built against (javax.inject annotations).
val hk2Version: String = "2.6.1"
// jakarta.validation-api 2.x still ships the javax.validation packages; 3.x renames them.
val jakartaValidationVersion: String = "2.0.2"
val artifactName = "${rootProject.name}-spark-${sparkMajorVersion}_$scalaVersion"

// The connector's shared sources are compiled here rather than consumed as a jar, so that every
// supported Spark version builds them against its own API. The spark40 directory holds the shared
// classes whose superclass constructor differs on this line; everything else this build needs its
// own copy of lives in src/main/java.
val sparkCommonDir = project(":spark-connector").projectDir.resolve("spark-common")

tasks.withType<ScalaCompile>().configureEach {
  scalaCompileOptions.additionalParameters = listOf("-release:17")
}

sourceSets {
  named("main") {
    scala.srcDir("$sparkCommonDir/src/main/scala")
    java {
      setSrcDirs(
        listOf(
          "$sparkCommonDir/src/main/java",
          "$sparkCommonDir/src/main/paimon",
          "$sparkCommonDir/src/main/spark40",
          "src/main/java"
        )
      )
    }
    resources {
      setSrcDirs(listOf("src/main/resources"))
    }
  }
  named("test") {
    java {
      setSrcDirs(
        listOf(
          "$sparkCommonDir/src/test/java",
          "src/test/java"
        )
      )
    }
    resources {
      setSrcDirs(listOf("src/test/resources"))
    }
  }
}

// The source dirs above reach outside this project, and Spotless rejects cross-project targets.
// The shared tree is formatted by the :spark-connector project that owns it, so scope Spotless here
// to this module's own sources.
plugins.withId("com.diffplug.spotless") {
  configure<SpotlessExtension> {
    java {
      target(project.fileTree("src") { include("**/*.java") })
    }
  }
}

// The ITs run an embedded Gravitino server, which serves REST on Jetty 9 (javax.servlet) with
// Jersey 2 (javax.ws.rs) and HK2 2.x (javax.inject). Spark 4 brings the jakarta flavor of these
// transitively via spark-hive, and Gradle's conflict resolution upgrades the server's copies:
// Jersey 2.41 -> 3.0.x (Jetty 9 then rejects the ServletContainer: "is not a javax.servlet.Servlet"),
// HK2 2.6.1 -> 3.0.x (HK2 3 reads jakarta.inject annotations, so Jersey 2's javax.inject-annotated
// RequestContext is no longer seen as a singleton), and jakarta.validation-api 2.0.2 -> 3.0.x
// (the 2.x jar still holds the javax.validation packages Jersey 2 looks up). Pin the test classpath
// back to the javax flavor. Tests only: the Spark 4 connector runtime jar bundles neither Jersey
// nor the Gravitino server.
configurations.testRuntimeClasspath {
  resolutionStrategy {
    force("javax.ws.rs:javax.ws.rs-api:$javaxWsRsVersion")
    force("org.glassfish.jersey.core:jersey-server:$jerseyVersion")
    force("org.glassfish.jersey.core:jersey-common:$jerseyVersion")
    force("org.glassfish.jersey.core:jersey-client:$jerseyVersion")
    force("org.glassfish.jersey.containers:jersey-container-servlet:$jerseyVersion")
    force("org.glassfish.jersey.containers:jersey-container-servlet-core:$jerseyVersion")
    force("org.glassfish.jersey.containers:jersey-container-jetty-http:$jerseyVersion")
    force("org.glassfish.jersey.inject:jersey-hk2:$jerseyVersion")
    force("org.glassfish.hk2:hk2-api:$hk2Version")
    force("org.glassfish.hk2:hk2-locator:$hk2Version")
    force("org.glassfish.hk2:hk2-utils:$hk2Version")
    force("org.glassfish.hk2.external:aopalliance-repackaged:$hk2Version")
    force("org.glassfish.hk2.external:jakarta.inject:$hk2Version")
    force("jakarta.validation:jakarta.validation-api:$jakartaValidationVersion")
  }
}

dependencies {
  implementation(project(":catalogs:catalog-common")) {
    exclude("org.apache.logging.log4j")
  }
  implementation(project(":bundles:aws")) {
    exclude("*")
  }
  implementation(libs.guava)
  implementation(libs.caffeine)

  compileOnly("org.apache.kyuubi:kyuubi-spark-connector-hive_$scalaVersion:$kyuubiVersion")
  compileOnly("org.apache.spark:spark-catalyst_$scalaVersion:$sparkVersion") {
    exclude("com.fasterxml.jackson")
  }
  compileOnly("org.apache.spark:spark-core_$scalaVersion:$sparkVersion")
  compileOnly("org.apache.spark:spark-sql_$scalaVersion:$sparkVersion")
  compileOnly(project(":clients:client-java-runtime", configuration = "shadow"))
  compileOnly("org.apache.iceberg:iceberg-spark-runtime-${sparkMajorVersion}_$scalaVersion:$icebergVersion")
  compileOnly(libs.lance.namespace.apache.client)
  compileOnly(libs.aws.glue)
  compileOnly(paimonSpark) {
    isTransitive = false
  }

  annotationProcessor(libs.lombok)
  compileOnly(libs.lombok)

  testAnnotationProcessor(libs.lombok)
  testCompileOnly(libs.lombok)

  testImplementation(project(":api")) {
    exclude("org.apache.logging.log4j")
  }
  testImplementation(project(":catalogs:catalog-glue")) {
    exclude("org.apache.logging.log4j")
  }
  testImplementation(project(":catalogs:catalog-jdbc-common")) {
    exclude("org.apache.logging.log4j")
  }
  testImplementation(project(":catalogs:hive-metastore-common")) {
    exclude("*")
  }
  testImplementation(project(":clients:client-java")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }
  testImplementation(project(":core")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }
  testImplementation(project(":common")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }
  testImplementation(project(":integration-test-common", "testArtifacts")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }
  testImplementation(project(":server")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }
  testImplementation(project(":server-common")) {
    exclude("org.apache.logging.log4j")
    exclude("org.slf4j")
  }

  testImplementation(libs.awaitility)
  testImplementation(libs.mockito.core)
  testImplementation(libs.mockito.inline)
  testImplementation(libs.nimbus.jose.jwt)
  // Spark 3.x pulled javax.ws.rs transitively via spark-hive; Spark 4 no longer does, so the
  // embedded MiniGravitino server started by the ITs needs the JAX-RS API added explicitly.
  testImplementation(libs.javax.ws.rs.api)
  // Iceberg's GlueCatalog references several AWS SDK modules at runtime; must be on test classpath
  testImplementation(libs.aws.dynamodb)
  testImplementation(libs.aws.glue)
  testImplementation(libs.aws.kms)
  testImplementation(libs.aws.s3)
  testImplementation(libs.aws.sts)
  testImplementation(libs.hadoop3.aws) {
    exclude("software.amazon.awssdk", "bundle")
  }
  testImplementation(libs.bundles.hadoop.aws.sdk)
  // hadoop-aws declares hadoop-client-api as provided; add it explicitly so S3AFileSystem can load
  // org.apache.hadoop.fs.impl.prefetch.PrefetchingStatistics (added in 3.3.5) at runtime.
  testImplementation(libs.hadoop3.client.api)
  // Spark brings an older hadoop-client-runtime; keep it on the same version as hadoop-client-api.
  testImplementation(libs.hadoop3.client.runtime)
  testImplementation(libs.hive2.common) {
    exclude("com.sun.jersey")
    exclude("org.apache.curator")
    exclude("org.apache.logging.log4j")
    // use hadoop from Spark
    exclude("org.apache.hadoop")
    exclude("org.eclipse.jetty.aggregate", "jetty-all")
    exclude("org.eclipse.jetty.orbit", "javax.servlet")
  }
  testImplementation(libs.hive2.metastore) {
    exclude("co.cask.tephra")
    exclude("com.github.joshelser")
    exclude("com.google.code.findbugs", "jsr305")
    exclude("com.google.code.findbugs", "sr305")
    exclude("com.tdunning", "json")
    exclude("com.zaxxer", "HikariCP")
    exclude("com.sun.jersey")
    exclude("io.dropwizard.metrics")
    exclude("javax.transaction", "transaction-api")
    exclude("org.apache.avro")
    exclude("org.apache.curator")
    exclude("org.apache.hbase")
    exclude("org.apache.hadoop")
    exclude("org.apache.hive", "hive-common")
    exclude("org.apache.hive", "hive-shims")
    exclude("org.apache.logging.log4j")
    exclude("org.apache.parquet", "parquet-hadoop-bundle")
    exclude("org.apache.zookeeper")
    exclude("org.eclipse.jetty.aggregate", "jetty-all")
    exclude("org.eclipse.jetty.orbit", "javax.servlet")
    exclude("org.slf4j")
  }
  testImplementation(paimonSpark) {
    isTransitive = false
  }
  testImplementation(project(":catalogs:catalog-lakehouse-paimon")) {
    isTransitive = false
  }
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.junit.jupiter.params)
  testImplementation(libs.lance.namespace.apache.client)
  testImplementation(libs.mysql.driver)
  testImplementation(libs.postgresql.driver)
  testImplementation(libs.testcontainers)

  // iceberg-core must precede iceberg-spark-runtime: RESTSerializers#registerAll has a different
  // signature in each, and the MiniGravitino server needs the iceberg-core one.
  testImplementation("org.apache.iceberg:iceberg-core:$icebergVersion")
  testImplementation("org.apache.iceberg:iceberg-spark-runtime-${sparkMajorVersion}_$scalaVersion:$icebergVersion")
  testImplementation("org.apache.iceberg:iceberg-hive-metastore:$icebergVersion")
  testImplementation("org.apache.kyuubi:kyuubi-spark-connector-hive_$scalaVersion:$kyuubiVersion")
  testImplementation("org.apache.spark:spark-hive_$scalaVersion:$sparkVersion") {
    // conflict with Gravitino server jersey
    exclude("org.glassfish.jersey.core")
    exclude("org.glassfish.jersey.containers")
    exclude("org.glassfish.jersey.inject")
    exclude("com.sun.jersey")
    exclude("com.fasterxml.jackson")
    exclude("com.fasterxml.jackson.core")
    // use hadoop from Spark
    exclude("org.apache.hadoop", "hadoop-common")
  }
  testImplementation("org.scala-lang.modules:scala-collection-compat_$scalaVersion:$scalaCollectionCompatVersion")
  testImplementation("org.apache.spark:spark-catalyst_$scalaVersion:$sparkVersion")
  testImplementation("org.apache.spark:spark-core_$scalaVersion:$sparkVersion")
  testImplementation("org.apache.spark:spark-sql_$scalaVersion:$sparkVersion")

  testRuntimeOnly(libs.junit.jupiter.engine)
}

// runtimeJars writes to the same build/libs directory as the Paimon catalog JAR.
// Order the tasks when both are scheduled without pulling runtime JARs into compile-only builds.
tasks.named("compileTestJava") {
  mustRunAfter(":catalogs:catalog-lakehouse-paimon:runtimeJars")
}

tasks.test {
  val skipITs = project.hasProperty("skipITs")
  val enableSparkSQLITs = project.hasProperty("enableSparkSQLITs")
  if (!enableSparkSQLITs) {
    exclude("**/integration/test/sql/**")
  }
  if (skipITs) {
    exclude("**/integration/test/**")
  } else {
    dependsOn(tasks.jar)
    dependsOn(":catalogs:catalog-lakehouse-iceberg:jar")
    dependsOn(":catalogs:catalog-hive:jar")
    dependsOn(":catalogs:catalog-lakehouse-paimon:jar")
    dependsOn(":catalogs:catalog-lakehouse-paimon:runtimeJars")
    dependsOn(":iceberg:iceberg-rest-server:jar")
    dependsOn(":lance:lance-rest-server:jar")
    dependsOn(":catalogs:catalog-jdbc-mysql:jar")
    dependsOn(":catalogs:catalog-jdbc-postgresql:jar")

    // Spark 4's web UI serves its REST API with Jersey 3 (jakarta.servlet) on its shaded Jetty,
    // while the embedded Gravitino server needs Jersey 2 (javax.servlet) on Jetty 9 -- the two
    // cannot coexist on one classpath, and the block above pins Jersey to 2.x for the server. The
    // ITs never look at the UI, so turn it off. SparkConf loads defaults from "spark.*" system
    // properties, so this reaches the session without touching the shared SparkEnvIT.
    systemProperty("spark.ui.enabled", "false")
  }
}

tasks.withType<Jar> {
  archiveBaseName.set(artifactName)
}

publishing {
  publications {
    withType<MavenPublication>().configureEach {
      artifactId = artifactName
    }
  }
}

tasks.clean {
  delete("derby.log")
  delete("metastore_db")
  delete("spark-warehouse")
}

tasks.named<Jar>("sourcesJar") {
  duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}
