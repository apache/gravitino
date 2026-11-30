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

configurations.all {
  resolutionStrategy.eachDependency {
    if (requested.group == "org.apache.logging.log4j") {
      throw GradleException("Dependency 'org.apache.logging.log4j' is not allowed.")
    }
  }
}

// Everything packaged into the shaded runtime jar. Declaring these as `implementation` would make
// Gradle publish them as `runtime` scoped POM dependencies and list them in the Gradle module
// metadata, so resolving the coordinate would download the modules and third-party libraries the
// jar already contains. See https://github.com/apache/gravitino/issues/13171
val shadedDependencies by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = true
}

dependencies {
  shadedDependencies(project(":clients:client-java"))

  testImplementation(libs.junit.jupiter.api)
  testImplementation(gradleTestKit())
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks.withType<ShadowJar>(ShadowJar::class.java) {
  isZip64 = true
  configurations = listOf(shadedDependencies)
  archiveClassifier.set("")
  // Exclude multi-release classes (such as jackson-core's Java 9 module-info and Java 11/17/21
  // helpers, where Java 21 classes also fail shadow's ASM reader). The shaded jar manifest does not
  // set Multi-Release: true, so nothing under META-INF/versions/ is ever loaded.
  exclude("META-INF/versions/**")

  // Exclude server-side JDBC pooling utilities. These classes reference commons-dbcp2 which is
  // declared compileOnly in :common and therefore never bundled here. Including them produces a
  // broken relocated reference (BasicDataSource renamed to the shaded package, but the actual
  // shaded class absent). Connector runtime JARs placed on Spark/Flink/Hadoop classpaths would
  // then shadow the working copy in gravitino-jobs.jar via parent-first class delegation, causing
  // NoClassDefFoundError at runtime. See https://github.com/apache/gravitino/issues/10508
  exclude("org/apache/gravitino/utils/jdbc/**")

  // Relocate dependencies to avoid conflicts
  relocate("com.google", "org.apache.gravitino.shaded.com.google")
  relocate("com.fasterxml", "org.apache.gravitino.shaded.com.fasterxml")
  relocate("org.apache.httpcomponents", "org.apache.gravitino.shaded.org.apache.httpcomponents")
  relocate("org.apache.commons", "org.apache.gravitino.shaded.org.apache.commons")
  relocate("org.antlr", "org.apache.gravitino.shaded.org.antlr")

  mergeServiceFiles()
}

tasks.jar {
  dependsOn(tasks.named("shadowJar"))
  archiveClassifier.set("empty")
}

// Stage the generated publication as a plain Maven-layout repository for
// TestRuntimePublicationConsumer. This avoids publishToMavenLocal, whose signing tasks require a
// signatory that local and CI test runs do not have.
val consumerArtifactName = "${rootProject.name.lowercase()}-${project.name}"
val consumerRepo = layout.buildDirectory.dir("consumer-test-repo")
val stageRuntimePublication by tasks.registering(Sync::class) {
  dependsOn(
    "shadowJar",
    "generatePomFileForMavenJavaPublication",
    "generateMetadataFileForMavenJavaPublication"
  )
  into(
    consumerRepo.map {
      it.dir("${project.group.toString().replace('.', '/')}/$consumerArtifactName/${project.version}")
    }
  )
  from(layout.buildDirectory.file("publications/MavenJava/pom-default.xml")) {
    rename { "$consumerArtifactName-${project.version}.pom" }
  }
  from(layout.buildDirectory.file("publications/MavenJava/module.json")) {
    rename { "$consumerArtifactName-${project.version}.module" }
  }
  from(tasks.named<ShadowJar>("shadowJar").flatMap { it.archiveFile })
}

tasks.test {
  useJUnitPlatform()
  val runtimeJar = tasks.named<ShadowJar>("shadowJar")
  dependsOn(runtimeJar)
  // TestRuntimePublicationConsumer resolves the staged coordinate from consumerRepo.
  dependsOn(stageRuntimePublication)
  inputs.dir(consumerRepo)
  inputs.file(runtimeJar.flatMap { it.archiveFile })
  inputs.dir(rootProject.file("dev/release/maven"))
  inputs.files(shadedDependencies)
  systemProperty(
    "runtimeCoordinate",
    "${project.group}:$consumerArtifactName:${project.version}"
  )
  systemProperty("expectedRuntimeJar", runtimeJar.get().archiveFileName.get())
  systemProperty("consumerRepo", consumerRepo.get().asFile.absolutePath)
  doFirst {
    systemProperty("artifactPath", runtimeJar.get().archiveFile.get().asFile.absolutePath)
    systemProperty("legalTemplates", rootProject.file("dev/release/maven").absolutePath)
    systemProperty("dependencyJars", shadedDependencies.asPath)
    shadedDependencies.resolvedConfiguration.resolvedArtifacts.forEach { artifact ->
      val id = artifact.moduleVersion.id
      val classifier = artifact.classifier?.let { "/$it" } ?: ""
      systemProperty("dependencyPrefix.${artifact.file.name}", "META-INF/licenses/${id.group}/${id.name}/${id.version}$classifier/")
    }
  }
}
