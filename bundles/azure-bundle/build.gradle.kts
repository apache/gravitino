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
  implementation(project(":bundles:azure")) {
    // There is already a dependency on commons-logging v1.2 in hadoop-azure, so exclude the one
    // from the bundle.
    exclude(group = "commons-logging", module = "commons-logging")
  }

  implementation(libs.azure.identity)
  implementation(libs.azure.storage.file.datalake)
  // hadoop-azure 3.4 uses Commons IO (workload identity, identity mapping and the blob endpoint
  // client), which hadoop-client-runtime shades for its own use only.
  implementation(libs.commons.io)
  implementation(libs.hadoop3.abs)
  implementation(libs.hadoop3.client.api)
  implementation(libs.hadoop3.client.runtime)

  testImplementation(libs.junit.jupiter.api)
  testImplementation(libs.slf4j.api)
  testRuntimeOnly(libs.junit.jupiter.engine)
}

configurations.runtimeClasspath {
  // reactor-netty-http 1.3 brings in the optional HTTP/3 support. Its Java classes are small and
  // must stay, because reactor-netty checks them (Http3.isHttp3Available) when it opens the first
  // TLS connection. The native QUIC libraries for five platforms add about 33 MB and are only
  // used by HTTP/3, which the Azure SDK client does not use (it uses HTTP/1.1 and HTTP/2), so
  // leave them out. Without them Quic.isAvailable() returns false.
  exclude(group = "io.netty", module = "netty-codec-native-quic")
}

tasks.withType(ShadowJar::class.java) {
  isZip64 = true
  configurations = listOf(project.configurations.runtimeClasspath.get())
  archiveClassifier.set("")
  // Exclude multi-release classes (such as reactor-core's Java 11/21 helpers, where Java 21
  // classes also fail shadow's ASM reader). The shaded jar manifest does not set
  // Multi-Release: true, so nothing under META-INF/versions/ is ever loaded.
  exclude("META-INF/versions/**")

  dependencies {
    exclude(dependency("org.slf4j:slf4j-api"))
    // The optional OpenSSL provider contains LGPL code. Hadoop's default mode falls back to JSSE.
    exclude(dependency("org.wildfly.openssl:wildfly-openssl"))

    // Exclude Gravitino modules to prevent class duplication and "Split Packages" issues.
    // These modules (api, common, catalogs) are already provided by the Gravitino server and gravitino-filesystem-hadoop3-runtime.
    // Including them here would cause the Relocation rules below to incorrectly modify
    // method signatures (e.g., JsonUtils.anyFieldMapper returning a shaded ObjectMapper),
    // leading to java.lang.NoSuchMethodError at runtime.
    exclude(project(":api"))
    exclude(project(":common"))
    exclude(project(":catalogs:catalog-common"))
    exclude(project(":catalogs:hadoop-common"))
  }

  // Relocate dependencies to avoid conflicts
  relocate("com.ctc.wstx", "org.apache.gravitino.azure.shaded.com.ctc.wstx")
  relocate("com.fasterxml", "org.apache.gravitino.azure.shaded.com.fasterxml")
  relocate("com.google", "org.apache.gravitino.azure.shaded.com.google")
  relocate("com.microsoft.aad", "org.apache.gravitino.azure.shaded.com.microsoft.aad")
  relocate("com.nimbusds", "org.apache.gravitino.azure.shaded.com.nimbusds")
  relocate("com.sun.jna", "org.apache.gravitino.azure.shaded.com.sun.jna")
  relocate("io.netty", "org.apache.gravitino.azure.shaded.io.netty")
  relocate("net.minidev", "org.apache.gravitino.azure.shaded.net.minidev")
  relocate("net.jcip.annotations", "org.apache.gravitino.azure.shaded.net.jcip.annotations")
  relocate("org.apache.commons", "org.apache.gravitino.azure.shaded.org.apache.commons")
  relocate("org.apache.httpcomponents", "org.apache.gravitino.azure.shaded.org.apache.httpcomponents")
  relocate("org.checkerframework", "org.apache.gravitino.azure.shaded.org.checkerframework")
  relocate("org.codehaus.stax2", "org.apache.gravitino.azure.shaded.org.codehaus.stax2")
  relocate("org.eclipse.jetty", "org.apache.gravitino.azure.shaded.org.eclipse.jetty")
  relocate("org.objectweb.asm", "org.apache.gravitino.azure.shaded.org.objectweb.asm")
  relocate("org.reactivestreams", "org.apache.gravitino.azure.shaded.org.reactivestreams")
  relocate("reactor", "org.apache.gravitino.azure.shaded.reactor")

  mergeServiceFiles()
}

tasks.jar {
  dependsOn(tasks.named("shadowJar"))
  archiveClassifier.set("empty")
}

tasks.compileJava {
  dependsOn(":catalogs:catalog-fileset:runtimeJars")
}

tasks.test {
  val bundle = tasks.named<ShadowJar>("shadowJar")
  dependsOn(bundle)
  inputs.file(bundle.flatMap { it.archiveFile })
  doFirst { systemProperty("shadowJarPath", bundle.get().archiveFile.get().asFile.absolutePath) }
}
