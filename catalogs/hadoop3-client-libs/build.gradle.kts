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
  `java-library`
}

// The shaded Hadoop client jars, packaged once in the binary package as the shared library group
// "hadoop3-client" (shared-libs/hadoop3-client). A catalog or authorization plugin that depends on
// this project gets the jars on its compile and test classpaths as usual, but its packaged libs
// directory lists the group in libs/shared-libs.txt instead of carrying its own copy of the jars.
val sharedJars: Configuration by configurations.creating {
  isCanBeConsumed = false
  isCanBeResolved = true
  isTransitive = false
}

dependencies {
  listOf(libs.hadoop3.client.api, libs.hadoop3.client.runtime).forEach {
    api(it)
    sharedJars(it)
  }
}

tasks {
  register("copyLibs", Copy::class) {
    from(sharedJars)
    into("$rootDir/distribution/package/shared-libs/hadoop3-client")
  }
}

tasks.withType<PublishToMavenLocal>().configureEach { enabled = false }
tasks.withType<PublishToMavenRepository>().configureEach { enabled = false }
