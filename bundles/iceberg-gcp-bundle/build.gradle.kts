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
  // Align Guava with the version Gravitino uses. The Google auth and HTTP client libraries come from
  // the Iceberg bundle: adding google-auth 1.28.0 here replaced them with older classes that
  // google-cloud-storage 2.73.0 of the bundle cannot link with.
  implementation(libs.guava)
  implementation(libs.iceberg.gcp.bundle)
  testImplementation(libs.iceberg.api)
  testImplementation(libs.iceberg.common)
  testImplementation("org.apache.iceberg:iceberg-bundled-guava:${libs.versions.iceberg.get()}")
  testImplementation(libs.iceberg.core) {
    // The tests load the bundle in an isolated class loader, together with iceberg-gcp only.
    isTransitive = false
  }
  testImplementation(libs.iceberg.gcp) {
    isTransitive = false
  }
  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.slf4j.api)
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks.withType(ShadowJar::class.java) {
  isZip64 = true
  includeEmptyDirs = false
  configurations = listOf(project.configurations.runtimeClasspath.get())
  archiveClassifier.set("")
  // Exclude multi-release classes (the GCP bundle has Java 11, 17 and 21 classes there). The
  // manifest of the shaded jar does not set Multi-Release: true, so nothing under
  // META-INF/versions/ is ever loaded.
  exclude("META-INF/versions/**")

  dependencies {
    exclude(dependency("org.slf4j:slf4j-api"))
  }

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
  doFirst {
    systemProperty("shadowJarPath", bundle.get().archiveFile.get().asFile.absolutePath)
    systemProperty("guavaVersion", libs.versions.guava.get())
  }
}
