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

if [ "$#" -ne 3 ]; then
  echo "Usage: $0 <resolved-dependency-directory> <image-package-directory> <experimental-version>" >&2
  exit 2
fi

dependency_dir="$1"
package_dir="$2"
experimental_version="$3"

if [ -z "${experimental_version}" ]; then
  echo "ERROR: The experimental Iceberg version is required" >&2
  exit 1
fi
if [ ! -f "${package_dir}/LICENSE" ] || [ ! -f "${package_dir}/NOTICE" ]; then
  echo "ERROR: The image package must contain LICENSE and NOTICE" >&2
  exit 1
fi

shopt -s nullglob
experimental_jars=("${dependency_dir}"/iceberg-*-"${experimental_version}".jar)
if [ "${#experimental_jars[@]}" -eq 0 ]; then
  echo "ERROR: No experimental Iceberg JARs for ${experimental_version} in ${dependency_dir}" >&2
  exit 1
fi

experimental_lib_dir="${package_dir}/iceberg-rest-server-experiment/libs"
mkdir -p "${experimental_lib_dir}"
cp "${experimental_jars[@]}" "${experimental_lib_dir}/"

cat >> "${package_dir}/LICENSE" << EOF

This image includes Datastrato Experimental Iceberg ${experimental_version}
(com.datastrato:iceberg-*:${experimental_version}), licensed under the
Apache License, Version 2.0 above. Source: https://github.com/datastrato/iceberg
This fork includes Datastrato read restrictions and retains the org.apache.iceberg
Java packages. It is not an official Apache Iceberg release. Each artifact includes
its licensing and attribution details in META-INF/LICENSE and META-INF/NOTICE.
EOF

cat >> "${package_dir}/NOTICE" << EOF

Datastrato Experimental Iceberg (fork of Apache Iceberg)
This product includes modifications developed at Datastrato.
EOF

echo "INFO: Added ${#experimental_jars[@]} experimental Iceberg JARs to the image"
