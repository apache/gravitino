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

val shadedDependencies by configurations.creating {
  isCanBeConsumed = false
}

dependencies {
  shadedDependencies(libs.google.auth.cab) {
    // Share the auth and HTTP libraries with the GCS SDK. CAB's compiler and its private
    // dependencies are packaged here so that Iceberg's embedded CEL cannot override them.
    exclude(group = "com.google.auth", module = "google-auth-library-oauth2-http")
    exclude(group = "com.google.auth", module = "google-auth-library-credentials")
    exclude(group = "com.google.http-client")
    exclude(group = "com.google.guava")
    exclude(group = "com.google.code.gson")
  }
}

tasks.named<ShadowJar>("shadowJar") {
  configurations = listOf(shadedDependencies)
  archiveClassifier.set("")
  exclude("META-INF/versions/**")

  val shaded = "org.apache.gravitino.gcp.cab.shaded"
  relocate("dev.cel", "$shaded.dev.cel")
  relocate("com.google.crypto.tink", "$shaded.com.google.crypto.tink")
  relocate("com.google.protobuf", "$shaded.com.google.protobuf")
  relocate("com.google.re2j", "$shaded.com.google.re2j")
  relocate("org.antlr.v4", "$shaded.org.antlr.v4")
  relocate("org.threeten.extra", "$shaded.org.threeten.extra")

  mergeServiceFiles()
}

tasks.jar {
  dependsOn(tasks.named("shadowJar"))
  archiveClassifier.set("empty")
}
