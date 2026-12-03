#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null && pwd)"
installer="${script_dir}/gravitino/add-experimental-iceberg-jars.sh"
fixture_dir="$(mktemp -d)"
trap 'rm -rf "${fixture_dir}"' EXIT

dependency_dir="${fixture_dir}/resolved dependencies"
binary_dir="${fixture_dir}/binary package"
image_dir="${fixture_dir}/image package"
mkdir -p "${dependency_dir}" "${binary_dir}/iceberg-rest-server-experiment/libs" "${image_dir}"
printf 'Apache License\n' > "${binary_dir}/LICENSE"
printf 'Apache Gravitino\n' > "${binary_dir}/NOTICE"
printf 'Gravitino adapter\n' > "${binary_dir}/iceberg-rest-server-experiment/libs/gravitino-experiment.jar"
cp -R "${binary_dir}/." "${image_dir}/"

version=experimental-1.13.1
modules=(aliyun api aws aws-bundle azure bundled-guava common core gcp hive-metastore)
for module in "${modules[@]}"; do
  printf '%s\n' "${module}" > "${dependency_dir}/iceberg-${module}-${version}.jar"
done
printf 'stable\n' > "${dependency_dir}/iceberg-core-1.11.0.jar"
printf 'old\n' > "${dependency_dir}/iceberg-core-experimental-old.jar"

bash "${installer}" "${dependency_dir}" "${image_dir}" "${version}"
for module in "${modules[@]}"; do
  jar="iceberg-${module}-${version}.jar"
  cmp -s "${dependency_dir}/${jar}" "${image_dir}/iceberg-rest-server-experiment/libs/${jar}"
  test ! -e "${binary_dir}/iceberg-rest-server-experiment/libs/${jar}"
done
test ! -e "${image_dir}/iceberg-rest-server-experiment/libs/iceberg-core-1.11.0.jar"
test ! -e "${image_dir}/iceberg-rest-server-experiment/libs/iceberg-core-experimental-old.jar"
grep -Fq "Datastrato Experimental Iceberg ${version}" "${image_dir}/LICENSE"
grep -Fq 'not an official Apache Iceberg release' "${image_dir}/LICENSE"
grep -Fq 'modifications developed at Datastrato' "${image_dir}/NOTICE"
cmp -s "${image_dir}/iceberg-rest-server-experiment/libs/gravitino-experiment.jar" \
  "${binary_dir}/iceberg-rest-server-experiment/libs/gravitino-experiment.jar"
test "$(cat "${binary_dir}/LICENSE")" = 'Apache License'
test "$(cat "${binary_dir}/NOTICE")" = 'Apache Gravitino'

mkdir -p "${fixture_dir}/empty" "${fixture_dir}/missing legal files"
if bash "${installer}" "${fixture_dir}/empty" "${image_dir}" "${version}" 2>/dev/null; then
  echo "ERROR: Missing experimental JARs must fail image preparation" >&2
  exit 1
fi
if bash "${installer}" "${dependency_dir}" "${fixture_dir}/missing legal files" "${version}" 2>/dev/null; then
  echo "ERROR: Missing image legal files must fail image preparation" >&2
  exit 1
fi
if bash "${installer}" "${dependency_dir}" "${image_dir}" '' 2>/dev/null; then
  echo "ERROR: An empty experimental version must fail image preparation" >&2
  exit 1
fi

echo "OK: Optional experimental JARs and notices are installed only in the image package"
