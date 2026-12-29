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
import com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar

plugins {
  `maven-publish`
  id("java")
  alias(libs.plugins.shadow)
}

dependencies {
  // used by Gravitino credential vending
  implementation(libs.aws.policy) {
    exclude("*")
  }
  implementation(libs.iceberg.aws.bundle)
  // Include Gravitino AWS credential providers (S3SecretKeyProvider, etc.) for credential vending
  implementation(project(":bundles:aws"))
  testImplementation(libs.iceberg.api)
  testImplementation("org.apache.iceberg:iceberg-bundled-guava:${libs.versions.iceberg.get()}")
  // The runtime dependency of iceberg-aws 1.12.0 that S3InputStream uses to retry reads.
  testImplementation("dev.failsafe:failsafe:3.3.2")
  testImplementation(libs.iceberg.core) {
    isTransitive = false
  }
  testImplementation(libs.iceberg.aws) {
    // The tests load the bundle in an isolated class loader, together with iceberg-aws only.
    isTransitive = false
  }
  testImplementation(libs.iceberg.common)
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.slf4j.api)
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks.withType(ShadowJar::class.java) {
  isZip64 = true
  includeEmptyDirs = false
  configurations = listOf(project.configurations.runtimeClasspath.get())
  archiveClassifier.set("")

  dependencies {
    exclude(dependency("org.slf4j:slf4j-api"))
    // Exclude Gravitino modules to prevent class duplication with server classpath
    exclude(project(":api"))
    exclude(project(":common"))
    exclude(project(":catalogs:catalog-common"))
    exclude(project(":catalogs:hadoop-common"))
  }

  // Iceberg AWS bundle includes Log4j (before 1.10.1), so exclude to avoid conflicts
  // see https://github.com/apache/iceberg/pull/14225
  exclude("org/apache/log4j/**")
  exclude("org/apache/logging/log4j/**")
  // Exclude multi-release classes. The manifest of the shaded jar does not set Multi-Release: true,
  // so nothing under META-INF/versions/ is ever loaded.
  exclude("META-INF/versions/**")
  exclude("log4j.properties")
  exclude("log4j2.xml")
  exclude("log4j2.component.properties")

  mergeServiceFiles()
}

tasks.jar {
  dependsOn(tasks.named("shadowJar"))
  archiveClassifier.set("empty")
}
tasks.test {
  val bundle = tasks.named<ShadowJar>("shadowJar")
  dependsOn(bundle)
  inputs.file(bundle.flatMap { it.archiveFile })
  doFirst { systemProperty("shadowJarPath", bundle.get().archiveFile.get().asFile.absolutePath) }
}
