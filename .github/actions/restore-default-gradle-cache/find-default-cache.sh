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

prefix="setup-java-${RUNNER_OS}-$(node -p 'process.arch')-gradle-"
if ! key=$(gh cache list --repo "$GITHUB_REPOSITORY" --ref "refs/heads/$DEFAULT_BRANCH" \
    --key "$prefix" --sort created_at --order desc --limit 1 --json key --jq '.[0].key // empty'); then
  echo "::warning::Could not look up the Gradle cache on $DEFAULT_BRANCH. Continuing with normal dependency resolution."
  exit 0
fi
if [[ -z "$key" ]]; then
  echo "No Gradle cache found on $DEFAULT_BRANCH for $prefix"
  exit 0
fi

echo "Trying fallback key $key from $DEFAULT_BRANCH"
echo "key=$key" >> "$GITHUB_OUTPUT"
# setup-java includes these absolute paths in the archive version.
echo "gradle-home=$HOME/.gradle" >> "$GITHUB_OUTPUT"
