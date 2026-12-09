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
description = "catalog-lakehouse-delta"

plugins {
  `maven-publish`
  id("java")
  id("idea")
}

dependencies {
  compileOnly(project(":api"))
  compileOnly(project(":common"))
  compileOnly(project(":core"))
  implementation(libs.delta.kernel)
  implementation(libs.delta.kernel.defaults)
  implementation(libs.hadoop3.client.api)
  runtimeOnly(libs.hadoop3.client.runtime)
  runtimeOnly(libs.hadoop3.aws) {
    exclude("software.amazon.awssdk", "bundle")
  }
  runtimeOnly(libs.bundles.hadoop.aws.sdk)
  testImplementation(project(":api"))
  testImplementation(project(":common"))
  testImplementation(project(":core"))
  testImplementation(libs.junit.jupiter.api)
  testRuntimeOnly(libs.junit.jupiter.engine)
}

tasks {
  val runtimeJars by registering(Copy::class) {
    from(configurations.runtimeClasspath)
    into(layout.buildDirectory.dir("libs"))
  }

  jar { finalizedBy(runtimeJars) }

  register("copyLibAndConfig", Copy::class) {
    dependsOn(jar, runtimeJars)
    from(layout.buildDirectory.dir("libs")) { into("libs") }
    from("src/main/resources/lakehouse-delta.conf") { into("conf") }
    into("$rootDir/distribution/package/catalogs/lakehouse-delta")
  }
}
