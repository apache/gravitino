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
}

// Packaging-only module: the shaded Hadoop client jars that several plugins (the fileset and
// Iceberg catalogs and the Ranger authorization plugin) need. The binary package keeps a single
// copy of them under shared-libs/hadoop3-client, and each plugin's libs directory lists them in its
// shared libs manifest instead of carrying its own copy.
val sharedJars: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = true
  isTransitive = false
}

dependencies {
  sharedJars(libs.hadoop3.client.api)
  sharedJars(libs.hadoop3.client.runtime)
}

tasks {
  register("copyLibs", Copy::class) {
    from(sharedJars)
    into("$rootDir/distribution/package/shared-libs/hadoop3-client")
  }
}

tasks.withType<PublishToMavenLocal>().configureEach { enabled = false }
tasks.withType<PublishToMavenRepository>().configureEach { enabled = false }
