#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail

build() {
  local args=(
    --no-build-cache --max-workers=2 -PskipWeb=true
    "-Porg.gradle.java.installations.fromEnv=JAVA_HOME_24_${RUNNER_ARCH},JAVA_HOME_25_${RUNNER_ARCH}"
    -Porg.gradle.java.installations.auto-download=false
    --init-script dev/ci/gradle-cache/dependencies.init.gradle.kts
  )
  ./gradlew "${args[@]}" "$@" warmGradleDependencies compileDistribution -x test
  ./gradlew "${args[@]}" "$@" -PscalaVersion=2.13 \
    :spark-connector:spark-3.5:warmGradleDependencies :spark-connector:spark-3.5:testClasses
}

build_offline() {
  # gradlew otherwise downloads its launcher from GitHub before Gradle parses --offline.
  local gradle_home=${GRADLE_USER_HOME:-${HOME}/.gradle}
  cp "${gradle_home}/wrapper/gradle-wrapper.jar" gradle/wrapper/
  build --offline "-Dmaven.repo.local=$1"
}

if [[ "${1:-}" == --offline ]]; then
  build_offline "${RUNNER_TEMP}/empty-maven-repository"
  exit 0
fi

source_gradle_home=${GRADLE_USER_HOME:-${HOME}/.gradle}
build
./gradlew --stop
cp gradle/wrapper/gradle-wrapper.jar "${source_gradle_home}/wrapper/"

# Verify using only the Gradle directories that the workflow archives.
repo_dir=$(pwd)
verify_dir=$(mktemp -d "${RUNNER_TEMP}/verify-gradle-XXXXXX")
cleanup() {
  git -C "${repo_dir}" worktree remove --force "${verify_dir}/checkout" >/dev/null 2>&1 || true
  rm -rf "${verify_dir}"
}
trap cleanup EXIT
git worktree add --detach "${verify_dir}/checkout" HEAD
export GRADLE_USER_HOME="${verify_dir}/gradle"
mkdir -p "${GRADLE_USER_HOME}/caches"
ln -s "${source_gradle_home}/caches/modules-2" "${GRADLE_USER_HOME}/caches/modules-2"
ln -s "${source_gradle_home}/wrapper" "${GRADLE_USER_HOME}/wrapper"
cd "${verify_dir}/checkout"
build_offline "${verify_dir}/maven"
./gradlew --stop
