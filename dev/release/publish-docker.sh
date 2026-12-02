#!/bin/bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Build and publish Gravitino Docker images via GitHub Actions
#
# Usage: ./publish-docker.sh <tag|branch> --docker-version <version> [--trino-version <version>]
#                            [--workflow-ref <branch>] [--dry-run]
#
# Arguments:
#   <tag>                     A Git tag, typically a release candidate (e.g., v1.2.0-rc5).
#                             The tag must already exist on the remote apache/gravitino repository.
#   <branch>                  A Git branch name (e.g., main, branch-1.2). The workflow will
#                             build from the latest commit on that branch.
#   --docker-version <ver>    Docker image version tag to publish (e.g., 1.2.0-rc5). Required.
#                             This is used as the image tag, independent of the Git tag/branch.
#   --trino-version <ver>     Trino version used for the playground image (e.g., 478).
#                             Defaults to 478. The playground image tag will be:
#                             trino-<ver>-gravitino-<docker-version>
#   --workflow-ref <branch>   Branch whose docker-image.yml runs the build (default: main).
#                             The workflow then checks out <tag|branch> to build the images, so
#                             tags cut before a workflow change can still be published.
#   --dry-run                 Print the workflow commands that would be triggered without
#                             actually running them. Useful for previewing before publishing.
#
# Examples:
#   ./publish-docker.sh v1.2.0-rc5 --docker-version 1.2.0-rc5 --trino-version 478 --dry-run
#   ./publish-docker.sh v1.2.0-rc5 --docker-version 1.2.0-rc5 --trino-version 478
#
# Environment variables required (set in env file or shell profile):
#   GH_TOKEN              - GitHub personal access token with repo and workflow scopes
#
# The workflow signs in to Docker Hub with the DOCKERHUB_USER/DOCKERHUB_TOKEN
# secrets provided by ASF Infra, so no Docker credentials are needed here.
#
# This script triggers the docker-image.yml workflow for the following images:
#   - apache/gravitino:<docker-version>
#   - apache/gravitino-iceberg-rest:<docker-version>
#   - apache/gravitino-lance-rest:<docker-version>
#   - apache/gravitino-mcp-server:<docker-version>
#   - apache/gravitino-playground:trino-<trino-version>-gravitino-<docker-version>
#

set -e

SELF=$(cd "$(dirname "$0")" && pwd)

# Check required commands
for cmd in git gh; do
  if ! command -v "$cmd" > /dev/null 2>&1; then
    echo "ERROR: Required command '$cmd' is not installed or not in PATH."
    exit 1
  fi
done

# Parse arguments
DRY_RUN=false
INPUT_TAG=""
DOCKER_VERSION=""
TRINO_VER="478"
WORKFLOW_REF="main"
STATE_KEY="docker"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=true
      shift
      ;;
    --state-key)
      if [[ -z "${2:-}" || "$2" == -* ]]; then
        echo "ERROR: --state-key requires a non-empty value." >&2
        exit 1
      fi
      STATE_KEY="$2"
      shift 2
      ;;
    --docker-version)
      if [[ -z "${2:-}" || "$2" == -* ]]; then
        echo "ERROR: --docker-version requires a non-empty value." >&2
        exit 1
      fi
      DOCKER_VERSION="$2"
      shift 2
      ;;
    --trino-version)
      if [[ -z "${2:-}" || "$2" == -* ]]; then
        echo "ERROR: --trino-version requires a non-empty value." >&2
        exit 1
      fi
      TRINO_VER="$2"
      shift 2
      ;;
    --workflow-ref)
      if [[ -z "${2:-}" || "$2" == -* ]]; then
        echo "ERROR: --workflow-ref requires a non-empty value." >&2
        exit 1
      fi
      WORKFLOW_REF="$2"
      shift 2
      ;;
    -h|--help)
      cat << 'EOF'
Usage: publish-docker.sh <tag|branch> --docker-version <version> [--trino-version <version>]
                         [--workflow-ref <branch>] [--dry-run]

Arguments:
  <tag|branch>              Git tag (e.g., v1.2.0-rc5) or branch (e.g., main) to build the images
                            from. Must exist on the remote apache/gravitino repository.
  --docker-version <ver>    Docker image version tag to publish (e.g., 1.2.0-rc5). Required.
  --trino-version <ver>     Trino version for the playground image (default: 478).
  --workflow-ref <branch>   Branch whose docker-image.yml runs the build (default: main).
  --dry-run                 Preview mode, print commands without triggering workflows.

Environment variables:
  GH_TOKEN               GitHub token with repo/workflow permissions

Examples:
  publish-docker.sh v1.2.0-rc5 --docker-version 1.2.0-rc5 --trino-version 478 --dry-run
  publish-docker.sh v1.2.0-rc5 --docker-version 1.2.0-rc5 --trino-version 478

Images built:
  apache/gravitino:<docker-version>
  apache/gravitino-iceberg-rest:<docker-version>
  apache/gravitino-lance-rest:<docker-version>
  apache/gravitino-mcp-server:<docker-version>
  apache/gravitino-playground:trino-<trino-version>-gravitino-<docker-version>

EOF
      exit 0
      ;;
    *)
      if [[ -z "$INPUT_TAG" ]]; then
        INPUT_TAG="$1"
      else
        echo "ERROR: Unknown argument: $1"
        exit 1
      fi
      shift
      ;;
  esac
done

# Check required arguments
if [[ -z "$INPUT_TAG" ]]; then
  echo "ERROR: Missing tag/branch argument"
  echo "Usage: $0 <tag|branch> --docker-version <version> [--trino-version <version>] [--workflow-ref <branch>] [--dry-run]"
  exit 1
fi

if [[ -z "$DOCKER_VERSION" ]]; then
  echo "ERROR: Missing --docker-version argument"
  echo "Usage: $0 <tag|branch> --docker-version <version> [--trino-version <version>] [--workflow-ref <branch>] [--dry-run]"
  exit 1
fi

# Verify tag or branch exists on the remote
if ! git ls-remote --exit-code https://github.com/apache/gravitino.git "$INPUT_TAG" > /dev/null 2>&1; then
  echo "ERROR: Tag or branch '$INPUT_TAG' does not exist on remote 'apache/gravitino'"
  exit 1
fi

echo "Verified: $INPUT_TAG exists"

if ! git ls-remote --exit-code --heads https://github.com/apache/gravitino.git "$WORKFLOW_REF" > /dev/null 2>&1; then
  echo "ERROR: Workflow branch '$WORKFLOW_REF' does not exist on remote 'apache/gravitino'"
  exit 1
fi

# ---------------------------------------------------------------------------
# Stage state tracking: reuse the same .release-state/{TAG}/ convention as
# do-release.sh so all stage markers live together.
# ---------------------------------------------------------------------------
DOCKER_STATE_DIR="${RELEASE_STATE_DIR:-$SELF/.release-state}/${INPUT_TAG}"
DOCKER_STATE_FILE="${DOCKER_STATE_DIR}/${STATE_KEY}.done"

# A dry-run marker records the preview, so it must not stand in for a real run.
if [[ "$DRY_RUN" == "false" ]] && [[ -f "$DOCKER_STATE_FILE" ]] &&
  ! grep -q '^dry_run=true$' "$DOCKER_STATE_FILE"; then
  echo ""
  echo "=== Stage '${STATE_KEY}' is already complete ==="
  cat "$DOCKER_STATE_FILE"
  echo "To re-run, delete: $DOCKER_STATE_FILE"
  echo ""
  exit 0
fi

# Trino special version
TRINO_VERSION="${TRINO_VER}-gravitino-${DOCKER_VERSION}"

if [[ "$DRY_RUN" == "true" ]]; then
  echo "=== [DRY RUN] Preview Gravitino Docker Image Build ==="
else
  echo "=== Building Gravitino Docker Images ==="
fi
echo "Input: ${INPUT_TAG}"
echo "Workflow Ref: ${WORKFLOW_REF}"
echo "Docker Version: ${DOCKER_VERSION}"
echo "Trino Version: ${TRINO_VERSION}"

if [[ "$DRY_RUN" == "false" ]]; then
  if [[ -z "$GH_TOKEN" ]] && ! gh auth status > /dev/null 2>&1; then
    echo "ERROR: GH_TOKEN is not set and gh auth is not configured."
    echo "Either export GH_TOKEN or run: gh auth login"
    exit 1
  fi
fi
echo ""

# Image list
declare -a images=(
  "gravitino"
  "gravitino-iceberg-rest-server"
  "gravitino-lance-rest-server"
  "gravitino-mcp-server"
)

echo "=== Triggering Workflows ==="

# Build main images
for img in "${images[@]}"; do
  if [[ "$DRY_RUN" == "true" ]]; then
    echo "gh workflow run docker-image.yml -R apache/gravitino --ref ${WORKFLOW_REF} -f source_ref=${INPUT_TAG} -f image=${img} -f version=${DOCKER_VERSION}"
  else
    echo ">>> Triggering ${img}:${DOCKER_VERSION}"
    gh workflow run docker-image.yml -R apache/gravitino \
      --ref "${WORKFLOW_REF}" \
      -f source_ref="${INPUT_TAG}" \
      -f image="${img}" \
      -f docker_repo_name=apache \
      -f version="${DOCKER_VERSION}"
  fi
done

# Build Trino playground
if [[ "$DRY_RUN" == "true" ]]; then
  echo "gh workflow run docker-image.yml -R apache/gravitino --ref ${WORKFLOW_REF} -f source_ref=${INPUT_TAG} -f image=gravitino-playground:trino -f version=${TRINO_VERSION}"
else
  echo ">>> Triggering gravitino-playground:${TRINO_VERSION}"
  gh workflow run docker-image.yml -R apache/gravitino \
    --ref "${WORKFLOW_REF}" \
    -f source_ref="${INPUT_TAG}" \
    -f image="gravitino-playground:trino" \
    -f docker_repo_name=apache \
    -f version="${TRINO_VERSION}"
fi

echo ""
if [[ "$DRY_RUN" == "true" ]]; then
  echo "=== [DRY RUN] Preview Complete ==="
else
  echo "=== All workflows triggered ==="
  echo "View progress: https://github.com/apache/gravitino/actions/workflows/docker-image.yml"
fi

# Mark stage as done regardless of dry-run so the skill can track completion.
mkdir -p "$DOCKER_STATE_DIR"
{
  echo "completed_at=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "release=$INPUT_TAG"
  echo "docker_version=$DOCKER_VERSION"
  echo "trino_version=$TRINO_VERSION"
  [[ "$DRY_RUN" == "true" ]] && echo "dry_run=true"
  echo "info=All Docker image workflows dispatched to apache/gravitino"
} > "$DOCKER_STATE_FILE"
echo "Stage '${STATE_KEY}' marked as done. State file: $DOCKER_STATE_FILE"
