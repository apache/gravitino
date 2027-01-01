<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Gravitino Release Scripts

This directory contains the shell scripts used to tag, build, sign, stage, and finalize Apache Gravitino releases, publish release Docker images, update documentation versions, and verify source `LICENSE`/`NOTICE` references.

For an interactive agent-guided release workflow that also covers preflight checks, mailing-list votes, release notes, and GitHub Releases, see [`agent-skills/gravitino-release/README.md`](../../agent-skills/gravitino-release/README.md). For Maven artifact legal document templates and verification tasks, see [`maven/README.md`](./maven/README.md).

## Script Overview

| Path | Role | How to invoke |
| --- | --- | --- |
| `do-release.sh` | Main orchestrator for the `tag`, `build`, `docs`, `publish`, and `finalize` stages, with `.done` stage tracking and per-stage log files. | Run directly from `dev/release/` |
| `release-tag.sh` | Updates project versions, commits and creates the RC tag, bumps to the next SNAPSHOT version, and pushes to `gitbox.apache.org`. | Called by `do-release.sh` (`tag`) or standalone |
| `release-build.sh` | Builds, signs, stages, publishes, and finalizes release artifacts (`package`, `docs`, `publish-release`, `finalize`). | Called by `do-release.sh` or standalone |
| `release-util.sh` | Shared shell helpers (`get_release_info`, `read_config`, `run_silent`, `init_java`, `init_gradle`). | Sourced by other scripts (do not run directly) |
| `publish-docker.sh` | Dispatches `.github/workflows/docker-image.yml` via `gh` to build and push RC or final Docker images. | Run directly (separate from `do-release.sh`) |
| `update-java-doc-version.sh` | Updates `/docs/<version>/api` paths across `docs/**/*.md` and `version:` in `docs/open-api/openapi.yaml`. | Called by `release-tag.sh` or standalone |
| `check-license.sh` | Verifies that every source-tree file referenced in root `LICENSE` and `NOTICE` exists. | Run directly |
| `test-check-license.sh` | Regression test suite for `check-license.sh` (also executed in CI). | `bash dev/release/test-check-license.sh` |
| `mock/do-release.sh` | Mock version of `do-release.sh` that validates inputs and writes real `.done` state files without executing builds or pushes. | Run directly for workflow testing |
| `mock/publish-docker.sh` | Mock version of `publish-docker.sh` that prints simulated `gh workflow run` commands and writes `.done` state files. | Run directly for workflow testing |
| `maven/` | Base `LICENSE`/`NOTICE` templates, dependency license supplements (`dependencies.txt`), and legal-file tests for Maven artifacts. | See [`maven/README.md`](./maven/README.md) |

## Prerequisites

- **Java 17 (`JAVA_HOME`)**: `build.gradle.kts` requires JDK 17 to run Gradle, and `release-tag.sh` / `release-build.sh` require `JAVA_HOME` to be set with an executable `${JAVA_HOME}/bin/javac`.
- **CLI tools for `do-release.sh`**: `do-release.sh` checks upfront for `git`, `gpg`, `svn`, `twine`, `shasum`, `sha1sum`, `jq`, `make`, and either `md5` (macOS) or `md5sum` (Linux). `curl` is also required at runtime by `release-util.sh` and `release-build.sh`.
- **Additional tool for `finalize`**: `svnmucc` (part of Subversion) is required by `release-build.sh finalize` to move the RC directory to `dist/release` and drop the RC Python sdist in one atomic commit.
- **CLI tools for `publish-docker.sh`**: `git` and `gh` (GitHub CLI). Non-dry-run runs require `GH_TOKEN` (with `repo` and `workflow` scopes) or an active `gh auth login` session with write access to `apache/gravitino`. Docker Hub credentials are not needed locally; `docker-image.yml` uses ASF Infra secrets.
- **ASF committer account and GPG key**: You need an ASF committer account for `gitbox.apache.org`, ASF SVN (`dist.apache.org`), and Apache Nexus (`repository.apache.org`), plus a GPG signing key published in the Gravitino `KEYS` file. See [`docs/how-to-sign-releases.md`](../../docs/how-to-sign-releases.md) for GPG key setup and verification steps.
- **Supported OS for `update-java-doc-version.sh`**: macOS (`darwin*`) or Linux (`linux-gnu*`), checked via `$OSTYPE`.

## Environment Variables

### Credentials and Signing

| Variable | Required / Default | Format and Example | Purpose |
| --- | --- | --- | --- |
| `ASF_USERNAME` | Required in `do-release.sh -y`, `release-tag.sh`, and `release-build.sh`; prompted in interactive `do-release.sh` (default: `$LOGNAME`) | ASF committer ID without `@apache.org` (e.g., `jshao`) | Authenticates to `gitbox.apache.org`, ASF SVN, and Apache Nexus; also used by `do-release.sh` to derive `GIT_EMAIL`. |
| `ASF_PASSWORD` | Required for non-dry-run `do-release.sh`, `release-tag.sh`, and `release-build.sh`; prompted silently if unset (set to `***INVALID***` during `do-release.sh -n`) | Plain string (URL-encoded automatically for Git URLs) | ASF committer password for Git, SVN, and Nexus. Prefer this env var over `do-release.sh -t`. |
| `GPG_KEY` | Required in `do-release.sh -y` and `release-build.sh`; prompted in interactive `do-release.sh` (default: `<ASF_USERNAME>@apache.org`) | Any `gpg -u` key identifier: ASF email, key ID, or fingerprint (e.g., `jshao@apache.org` or `CC6BD9B0A3A31A7ACFF9E1383DF672F671B7F722`) | Key passed to `gpg -u "$GPG_KEY"` to detach-sign release tarballs, Python distributions, and Maven artifacts. |
| `GPG_PASSPHRASE` | Required for `do-release.sh` (including `-n` and `-s docs`) and `release-build.sh`; prompted silently if unset | Plain string | Unlocks `GPG_KEY` via `--passphrase-fd 0 --pinentry-mode loopback` (and imports `dev/release/gpg.key` when `RUNNING_IN_DOCKER=1`). Prefer this env var over `do-release.sh -p`. |
| `PYPI_API_TOKEN` | Required only for `finalize` (`do-release.sh -s finalize` and standalone `release-build.sh finalize`; `do-release.sh -n` skips only its upfront check while `release-build.sh finalize` still enforces it) | PyPI API token starting with `pypi-` (e.g., `pypi-AgEIcHlwaS5vcmc...`) | Authenticates `twine upload -u __token__` when publishing the final `apache_gravitino-<version>.tar.gz` to PyPI. Release candidates are never uploaded to PyPI. |
| `GH_TOKEN` | Required for non-dry-run `publish-docker.sh` only when `gh auth status` is not already authenticated | GitHub personal access token with `repo` and `workflow` scopes (e.g., `ghp_...` or `github_pat_...`) | Authenticates `gh workflow run docker-image.yml -R apache/gravitino`. |

### Release Metadata and Git Settings

| Variable | Required / Default | Format and Example | Purpose |
| --- | --- | --- | --- |
| `GIT_BRANCH` | Optional in `do-release.sh` (flag `-b`; auto-detects latest `branch-*` on GitHub if unset); required in standalone `release-tag.sh` | Branch name without `refs/heads/` or `origin/` (e.g., `branch-1.2`). Its `gradle.properties` must currently hold a `-SNAPSHOT` version. | Source branch to cut and tag the release from. Prefer passing `-b` explicitly because auto-detection uses lexical `sort -r`. |
| `RC_COUNT` | Optional in `do-release.sh` (flag `-r`; default `0` triggers auto-detection); required in standalone `release-build.sh` (`package`, `docs`, `publish-release`) unless `PYGRAVITINO_VERSION` contains `dev` | Positive integer (`1`, `2`, `3`, ...); `0` means auto-detect in `do-release.sh` | Release candidate number used for `RELEASE_TAG` (`v<version>-rc<RC_COUNT>`) and Python RC version (`<version>rc<RC_COUNT>`). Always pass `-r` explicitly for post-tag single-stage runs (`build`, `docs`, `publish`, `finalize`) and RC re-runs. |
| `RELEASE_VERSION` | Auto-derived in `do-release.sh`; required in standalone `release-tag.sh` and `release-build.sh finalize` | Semantic version without leading `v`, `-SNAPSHOT`, or `-rcN` (e.g., `1.2.0`) | Target release version written into version files, final Git tag `v<RELEASE_VERSION>`, PyPI package, and `dist/release/gravitino/<RELEASE_VERSION>`. If it contains `preview`, `release-tag.sh` pushes only the tag and skips pushing the branch bump commit. |
| `RELEASE_TAG` | Auto-derived as `v<RELEASE_VERSION>-rc<RC_COUNT>` in `do-release.sh`; required in standalone `release-tag.sh` and `release-build.sh finalize` | `v<RELEASE_VERSION>-rc<RC_COUNT>` (e.g., `v1.2.0-rc1`) | RC Git tag name, `dist/dev/gravitino/<RELEASE_TAG>` directory name, and `.release-state/<RELEASE_TAG>` subdirectory name. |
| `NEXT_VERSION` | Auto-derived in `do-release.sh`; required in standalone `release-tag.sh` | `<major>.<minor>.<patch>-SNAPSHOT` (e.g., `1.2.1-SNAPSHOT`) | Next development version committed to `GIT_BRANCH` after tagging. Python `setup.py` and `mcp-server/pyproject.toml` automatically convert `-SNAPSHOT` to `.dev0`. |
| `GIT_NAME` | Optional in `do-release.sh` (falls back to `git config user.name`; required in `-y` mode if `git config user.name` is unset); required in standalone `release-tag.sh` and `release-build.sh finalize` | Full name string (e.g., `Jane Doe`) | Sets `git config user.name` for release commits (`--global` during `release-build.sh finalize`). |
| `GIT_EMAIL` | Auto-set to `<ASF_USERNAME>@apache.org` in `do-release.sh`; required in standalone `release-tag.sh` and `release-build.sh finalize` | Email address (e.g., `jshao@apache.org`) | Sets `git config user.email` for release commits (`--global` during `release-build.sh finalize`). |
| `GIT_REF` | Auto-set in `do-release.sh` (`RELEASE_TAG`, or `GIT_BRANCH` on dry-run when the tag does not exist yet); optional in standalone `release-build.sh` (default: `main`) | Git tag, branch, or commit SHA (e.g., `v1.2.0-rc1`, `branch-1.2`) | Git ref checked out by `release-build.sh` for `package`, `docs`, and `publish-release`. |
| `GRAVITINO_PACKAGE_VERSION` | Auto-set to `RELEASE_TAG` in `do-release.sh`; optional in standalone `release-build.sh package` (default: `<GRAVITINO_VERSION>-<YYYY_MM_DD_HH_MM>-<git_hash>`) | Directory-safe identifier (e.g., `v1.2.0-rc1`) | Target subdirectory name under `dist/dev/gravitino/` and SVN commit message suffix in `release-build.sh package`. |
| `GRAVITINO_VERSION` | Optional; auto-parsed from `gradle.properties` at `GIT_REF` if unset | Version string (e.g., `1.2.0`) | Version used in source/binary tarball names, Javadoc output directory name, and Nexus staging description in `release-build.sh`. |
| `PYGRAVITINO_VERSION` | Optional; auto-parsed from `clients/client-python/setup.py` at `GIT_REF` if unset (always set to `RELEASE_VERSION` in `finalize`) | PEP 440 version string (e.g., `1.2.0` or `2.1.0.dev0`) | Base Python client version used by `release-build.sh` (`package` appends `rc<RC_COUNT>` unless the string contains `dev`; `docs` names the output `gravitino-<PYGRAVITINO_VERSION>-pydoc`). |

### Execution Control and Testing

| Variable | Required / Default | Format and Example | Purpose |
| --- | --- | --- | --- |
| `JAVA_HOME` | Required by `release-tag.sh` and `release-build.sh` (and all `do-release.sh` stages when `RUNNING_IN_DOCKER=0`); defaults to `/usr` when `RUNNING_IN_DOCKER=1` | Absolute path to a JDK 17 installation containing `bin/javac` (e.g., `/usr/lib/jvm/temurin-17-jdk-amd64`) | Validates `javac` in `init_java` and supplies the JDK 17 toolchain required by Gradle. |
| `RELEASE_STEP` | Optional; default empty (runs `tag`, `build`, `docs`, and `publish`, but never `finalize`) | One of `tag`, `build`, `docs`, `publish`, `finalize` | Equivalent to `do-release.sh -s <step>`. Runs only the specified stage. |
| `DRY_RUN` | Optional; default `0` | `0` (real run) or `1` (dry run) | Equivalent to `do-release.sh -n`. Skips remote pushes/uploads in `tag`, `build`, and `publish`. Not honored by `release-build.sh finalize`. |
| `FORCE` | Optional; default `0` | `0` (interactive) or `1` (non-interactive) | Equivalent to `do-release.sh -y`. Skips confirmation prompts and the tag-sync pause. |
| `RELEASE_STATE_DIR` | Optional; default `<script_dir>/.release-state` | Directory path (e.g., `/tmp/gravitino-release-state`) | Root directory for per-tag stage markers (`<RELEASE_STATE_DIR>/<tag>/<stage>.done`) used by `do-release.sh`, `publish-docker.sh`, and `mock/*`. |
| `RUNNING_IN_DOCKER` | Optional; default `0` | `0` or `1` | Internal container mode in `do-release.sh`. When `1`, imports `dev/release/gpg.key` using `GPG_PASSPHRASE`, prepends `$JAVA_HOME/bin` to `PATH` (or sets `JAVA_HOME=/usr`), sets `SKIP_TAG=1`, and skips `get_release_info` (the caller must pre-export all release variables). |
| `MOCK_FAIL_STAGE` | Optional (mock scripts only); unset by default | `tag`, `build`, `docs`, `publish`, `finalize` (for `mock/do-release.sh`), or `docker` (for `mock/publish-docker.sh`) | Forces the named mock stage to exit `1` without writing its `.done` file so failure and retry paths can be tested. |
| `MOCK_STAGE_DELAY` | Optional (`mock/do-release.sh` only); default `1` | Non-negative number of seconds accepted by `sleep` (e.g., `0`, `1`, `180`) | Sleep duration per simulated stage in `mock/do-release.sh`. |

### Important Variable Behavior Notes

- **Non-interactive (`-y`) requirements**: `do-release.sh` runs `get_release_info` before dispatching any stage, and `release-build.sh` checks credentials before dispatching any target. For a non-interactive `do-release.sh -y` run (even `-s docs` or `-n`), export `JAVA_HOME`, `ASF_USERNAME`, `GPG_KEY`, `GPG_PASSPHRASE`, `ASF_PASSWORD` (unless `-n`), and `GIT_NAME` (if `git config user.name` is unset). Export `PYPI_API_TOKEN` as well for `-s finalize`.
- **Variables overwritten by `do-release.sh`**: Unless `RUNNING_IN_DOCKER=1`, `get_release_info` unconditionally computes and overwrites `RELEASE_VERSION`, `RELEASE_TAG`, `NEXT_VERSION`, `GIT_EMAIL`, `GIT_REF`, and `GRAVITINO_PACKAGE_VERSION` from the remote `gradle.properties` on `GIT_BRANCH` and from `ASF_USERNAME`. In interactive mode you can override `RELEASE_VERSION`, `RC_COUNT`, and (in dry-run) `GIT_REF` at their prompts; in `-y` mode the computed values are always used.
- **Always pass `-r` for post-tag single stages and `finalize`**: Once `tag` pushes `v<version>-rc1` and bumps `gradle.properties` to the next `-SNAPSHOT`, `release-util.sh` computes an omitted `RC_COUNT` (`0`) as `(existing v<version>-rc* tags) + 1`. Even for a single RC (`rc1`), omitting `-r` on any subsequent single-stage run (`build`, `docs`, `publish`, or `finalize`) selects `rc<N+1>` (for example `rc2`), which does not exist.

## Release Workflow

A standard Apache Gravitino release follows this sequence:

```text
tag -> build -> docs -> publish -> docker (RC) -> [Apache PMC vote] -> finalize -> docker (final)
```

> **Working directory requirement**: Always run `do-release.sh` and `release-tag.sh` from inside `dev/release/` (ideally in a dedicated release checkout, not a dirty development tree). `release-tag.sh` clones the repository into the current working directory (`./gravitino`) while passing `$SELF/gravitino` to `update-java-doc-version.sh`, and `do-release.sh` / `release-build.sh` write stage logs (`*.log`), cloned directories, tarballs, and local docs into the current working directory.

### 1. Run RC Stages (`tag`, `build`, `docs`, `publish`)

Interactive mode (prompts for branch, version, RC number, credentials, and confirmation):

```bash
cd dev/release
export JAVA_HOME=/path/to/jdk-17
./do-release.sh
```

Non-interactive mode (recommended when running individual stages or automating):

```bash
cd dev/release
export JAVA_HOME=/path/to/jdk-17
export ASF_USERNAME="your-asf-id"
export ASF_PASSWORD="your-asf-password"
export GPG_KEY="your-asf-id@apache.org"
export GPG_PASSPHRASE="your-gpg-passphrase"
export GIT_NAME="Your Full Name"   # optional if git config user.name is set

# Run tag, build, docs, and publish sequentially (does not run finalize):
./do-release.sh -b branch-1.2 -r 1 -y

# Or run one stage at a time:
./do-release.sh -b branch-1.2 -r 1 -s tag -y
./do-release.sh -b branch-1.2 -r 1 -s build -y
./do-release.sh -b branch-1.2 -r 1 -s docs -y
./do-release.sh -b branch-1.2 -r 1 -s publish -y
```

### 2. Publish RC Docker Images

```bash
cd dev/release
export GH_TOKEN="your-github-token"   # optional if `gh auth login` is already active

# Preview workflow dispatches first:
./publish-docker.sh v1.2.0-rc1 --docker-version 1.2.0-rc1 --trino-version 478 --dry-run

# Trigger the GitHub Actions workflows:
./publish-docker.sh v1.2.0-rc1 --docker-version 1.2.0-rc1 --trino-version 478
```

### 3. Vote on the Release Candidate

Hold the release vote on `dev@gravitino.apache.org` (at least 72 hours, at least 3 binding `+1` votes). Release candidate Python packages are verified from ASF SVN `dist/dev` and are not published to PyPI.

### 4. Finalize the Release and Publish Final Docker Images

Run `finalize` **only after the vote passes**. It permanently creates the final `v<version>` Git tag, uploads the final Python package to PyPI, moves the RC artifacts from `dist/dev` to `dist/release` (dropping the RC Python sdist), and updates the public `KEYS` file.

```bash
cd dev/release
export PYPI_API_TOKEN="pypi-..."

# Pass the exact RC number (-r) that passed the vote:
./do-release.sh -b branch-1.2 -r 1 -s finalize -y

# Publish final Docker images from the newly created final tag:
./publish-docker.sh v1.2.0 --docker-version 1.2.0 --trino-version 478 --state-key docker-final --dry-run
./publish-docker.sh v1.2.0 --docker-version 1.2.0 --trino-version 478 --state-key docker-final
```

> **Post-release steps outside `dev/release/`**: Release the closed staging repository in Apache Nexus, draft release notes, create the GitHub Release page with the promoted artifacts from `dist/release`, and send the release announcement. See [`agent-skills/gravitino-release/SKILL.md`](../../agent-skills/gravitino-release/SKILL.md) for the release-note and GitHub Release steps.

### Stage State Tracking and Dry Runs

- **`.done` marker files**: Both `do-release.sh` and `publish-docker.sh` record completed stages under `${RELEASE_STATE_DIR:-dev/release/.release-state}/<tag>/<stage>.done`. If a stage's `.done` file already exists, the script prints its contents and skips that stage. To re-run a stage, delete its `.done` file.
- **Dry-run caveats**:
  - `do-release.sh -n` still writes `.done` marker files after `build`, `docs`, and `publish` succeed (and does not mark `tag.done` unless the tag already exists on GitHub). Point `RELEASE_STATE_DIR` to a scratch directory or delete `.release-state/<tag>/` before starting a real run.
  - `release-build.sh finalize` does not check `DRY_RUN`; do not pass `-n -s finalize` expecting a dry run. Use `mock/do-release.sh` to simulate `finalize`.
  - `publish-docker.sh --dry-run` writes `<state-key>.done` with `dry_run=true`, which a subsequent real run of `publish-docker.sh` automatically ignores.

## Script Reference

### `do-release.sh`

```text
Usage: ./do-release.sh [-b <branch>] [-s <step>] [-r <num>] [-n] [-p <pass>] [-t <pass>] [-y] [-h]
```

| Option | Env Equivalent | Description |
| --- | --- | --- |
| `-b <branch>` | `GIT_BRANCH` | Git branch to release (e.g., `branch-1.2`). |
| `-s <step>` | `RELEASE_STEP` | Run a single stage: `tag`, `build`, `docs`, `publish`, or `finalize`. Omitting `-s` runs `tag`, `build`, `docs`, and `publish` (never `finalize`). |
| `-r <num>` | `RC_COUNT` | Release candidate number (positive integer, e.g., `1` for `rc1`). |
| `-n` | `DRY_RUN=1` | Dry-run mode (skips remote pushes/uploads in `tag`, `build`, and `publish`). |
| `-p <pass>` | `GPG_PASSPHRASE` | GPG passphrase (insecure on CLI; prefer exporting `GPG_PASSPHRASE`). |
| `-t <pass>` | `ASF_PASSWORD` | ASF password (insecure on CLI; prefer exporting `ASF_PASSWORD`). |
| `-y` | `FORCE=1` | Non-interactive mode; skips prompts and tag-sync pause. |
| `-h` | — | Print help and exit. |

Stage execution mapping:

| Stage (`-s`) | Underlying command | Log file (CWD) | Dry-run (`-n`) behavior |
| --- | --- | --- | --- |
| `tag` | `release-tag.sh` | `tag.log` | Commits and tags locally into `./gravitino-tag`; skips `git push`. Skipped automatically if `RELEASE_TAG` already exists on GitHub. |
| `build` | `release-build.sh package` | `build.log` | Builds, signs, and checksums all tarballs locally; skips ASF SVN staging upload. |
| `docs` | `release-build.sh docs` | `docs.log` | Always local only; builds Javadoc and Python Sphinx docs. |
| `publish` | `release-build.sh publish-release` | `publish.log` | Builds and signs Scala 2.12 and 2.13 Maven artifacts locally, then removes temp repo; skips Nexus staging creation, upload, and close. |
| `finalize` | `release-build.sh finalize` | `finalize.log` | Irreversible; not guarded by `DRY_RUN`. Must be requested explicitly via `-s finalize`. |

### `release-tag.sh`

Clones `gitbox.apache.org/repos/asf/gravitino.git` at `GIT_BRANCH`, updates version files to `RELEASE_VERSION`, commits (`Preparing Gravitino release <RELEASE_TAG>`), tags `RELEASE_TAG`, then bumps files to `NEXT_VERSION`, commits (`Preparing development version <NEXT_VERSION>`), and pushes both the tag and branch (tag only when `RELEASE_VERSION` contains `preview`).

Files updated by `release-tag.sh`:
- `gradle.properties` (`version`)
- `clients/client-python/setup.py` (`version`, `-SNAPSHOT` converted to `.dev0` for `NEXT_VERSION`)
- `clients/filesystem-fuse/Cargo.toml` (`version`)
- `mcp-server/pyproject.toml` (`version`, `-SNAPSHOT` converted to `.dev0` for `NEXT_VERSION`)
- `dev/charts/gravitino/{Chart.yaml,values.yaml}`, `dev/charts/gravitino-iceberg-rest-server/{Chart.yaml,values.yaml}`, and `dev/charts/gravitino-lance-rest-server/{Chart.yaml,values.yaml}` (`appVersion`, patch-incremented chart `version`, and image `tag:` on fixed lines 34, 24, and 30 respectively)
- `docs/**/*.md` and `docs/open-api/openapi.yaml` via `update-java-doc-version.sh` (release commit only)

Standalone usage (run from `dev/release/`):

```bash
export JAVA_HOME=/path/to/jdk-17
export ASF_USERNAME="your-asf-id"
export ASF_PASSWORD="your-asf-password"
export GIT_NAME="Your Full Name"
export GIT_EMAIL="your-asf-id@apache.org"
export GIT_BRANCH="branch-1.2"
export RELEASE_VERSION="1.2.0"
export RELEASE_TAG="v1.2.0-rc1"
export NEXT_VERSION="1.2.1-SNAPSHOT"
./release-tag.sh
```

### `release-build.sh`

```text
Usage: ./release-build.sh <package|docs|publish-release|finalize>
```

- **`package`**: Clones `apache/gravitino` at `GIT_REF`, builds source (`gravitino-<ver>-src.tar.gz`), server, Iceberg REST server, Lance REST server, Trino connector (`gravitino-trino-connector-*-<ver>.tar.gz`), and Python RC (`apache_gravitino-<ver>rc<N>.tar.gz`) tarballs, generates `.asc` signatures and `.sha512` checksums, and commits them to `https://dist.apache.org/repos/dist/dev/gravitino/<GRAVITINO_PACKAGE_VERSION>/` unless `DRY_RUN=1`.
- **`docs`**: Runs `./gradlew :clients:client-java:build -x test` and `./gradlew :clients:client-python:doc`, copying output locally to `gravitino-<GRAVITINO_VERSION>-javadoc/` and `gravitino-<PYGRAVITINO_VERSION>-pydoc/`.
- **`publish-release`**: Builds and stages Maven artifacts for both `-PdefaultScalaVersion=2.12` and `-PdefaultScalaVersion=2.13` (retaining `.jar`, `.pom`, `.module`, and `cyclonedx` files), generates `.asc`, `.md5`, and `.sha1` files, uploads all modules except `docs/`, `web/`, `integration-test-common/`, and `integration-test/` to Apache Nexus staging (profile `170bb01395e84a`), and closes the staging repository unless `DRY_RUN=1`.
- **`finalize`**: Sets `git config --global user.name` and `git config --global user.email`, creates and pushes final tag `v<RELEASE_VERSION>` from `RELEASE_TAG` (if not already present), builds, signs, and uploads `apache_gravitino-<RELEASE_VERSION>.tar.gz` to PyPI via `twine`, moves `dist/dev/gravitino/<RELEASE_TAG>` to `dist/release/gravitino/<RELEASE_VERSION>` via `svnmucc` while excluding `apache_gravitino-<RELEASE_VERSION>rc*.tar.gz*`, and syncs `KEYS` from `dist/dev` to `dist/release`.

### `publish-docker.sh`

```text
Usage: ./publish-docker.sh <tag|branch> --docker-version <version> [--trino-version <version>] [--workflow-ref <branch>] [--state-key <key>] [--dry-run]
```

| Argument / Option | Default | Description |
| --- | --- | --- |
| `<tag\|branch>` | *(required)* | Remote Git tag (e.g., `v1.2.0-rc5`, `v1.2.0`) or branch (e.g., `branch-1.2`, `main`) on `apache/gravitino` to build images from. |
| `--docker-version <ver>` | *(required)* | Image tag version to publish (e.g., `1.2.0-rc5` or `1.2.0`). |
| `--trino-version <ver>` | `478` | Trino version embedded in the playground image tag (`trino-<ver>-gravitino-<docker-version>`). |
| `--workflow-ref <branch>` | `main` | Remote branch whose `.github/workflows/docker-image.yml` runs the build while checking out `<tag\|branch>` via `source_ref`. |
| `--state-key <key>` | `docker` | Marker filename under `<RELEASE_STATE_DIR>/<tag\|branch>/<key>.done` (e.g., use `docker-final` for final release images). |
| `--dry-run` | `false` | Print `gh workflow run` commands without triggering workflows. |
| `-h`, `--help` | — | Print help and exit. |

Images published (all under `docker_repo_name=apache`, without updating `latest`):
- `apache/gravitino:<docker-version>`
- `apache/gravitino-iceberg-rest:<docker-version>`
- `apache/gravitino-lance-rest:<docker-version>`
- `apache/gravitino-mcp-server:<docker-version>`
- `apache/gravitino-playground:trino-<trino-version>-gravitino-<docker-version>`

For triggering the same workflow manually from the GitHub Actions UI, see [`docs/publish-docker-images.md`](../../docs/publish-docker-images.md).

### `update-java-doc-version.sh`

```text
Usage: ./update-java-doc-version.sh <new_version> [project_dir]
```

- `<new_version>` *(required)*: Target version string (e.g., `1.2.0`).
- `[project_dir]` *(optional)*: Repository root path; defaults to `<script_dir>/../..`.

Detects the current version from the first `pathname:///docs/<version>/` link in `<project_dir>/docs/index.md`. If `<new_version>` differs, rewrites `/docs/<current>/api` to `/docs/<new>/api` in all `docs/**/*.md` files and updates `version: <current>` to `version: <new>` in `docs/open-api/openapi.yaml`. Supports macOS (`darwin*`) and Linux (`linux-gnu*`).

### `check-license.sh` and `test-check-license.sh`

```bash
# Check root LICENSE and NOTICE file references (defaults to repository root):
bash dev/release/check-license.sh [project_root]

# Run the self-contained regression test suite:
bash dev/release/test-check-license.sh
```

`check-license.sh` checks every explicit `./...` path and every unprefixed path whose first segment matches an existing directory in `project_root` across root `LICENSE` and `NOTICE`. It ignores URLs, external references such as `META-INF/NOTICE`, and `LICENSE.bin`/`NOTICE.bin` (which describe binary distribution layouts rather than the source tree). For missing files, it reports the file/line and lists candidate matches in the repository.

### Mock Scripts (`mock/`)

`mock/do-release.sh` and `mock/publish-docker.sh` accept the same CLI flags and environment variables as the real scripts and validate credentials and `.done` stage state, but replace real Git pushes, builds, uploads, and GitHub workflow dispatches with printed simulations.

```bash
# Simulate the full RC pipeline without delays:
cd dev/release/mock
export ASF_USERNAME="testuser" ASF_PASSWORD="dummy" GPG_KEY="testuser@apache.org" GPG_PASSPHRASE="dummy"
MOCK_STAGE_DELAY=0 ./do-release.sh -b branch-1.2 -r 1 -y

# Simulate a failure at the build stage (use a fresh state dir so build.done from the run above does not skip it):
RELEASE_STATE_DIR=/tmp/mock-fail-state MOCK_STAGE_DELAY=0 MOCK_FAIL_STAGE=build ./do-release.sh -b branch-1.2 -r 1 -s build -y

# Simulate Docker workflow dispatches:
./publish-docker.sh v1.2.0-rc1 --docker-version 1.2.0-rc1 --dry-run
```

Key differences from the real scripts:
- State files default to `dev/release/mock/.release-state/<tag>/` and logs are written to `dev/release/mock/<stage>.log`.
- `mock/do-release.sh` skips the upfront CLI tool check and `init_java` (`JAVA_HOME` is not required), ignores `RUNNING_IN_DOCKER`, and always writes `tag.done` (including under `-n`), while still invoking `release-util.sh`'s `get_release_info` (which queries GitHub for `gradle.properties` and remote tags).
- `mock/publish-docker.sh` skips remote `git ls-remote` verification; unlike the real `publish-docker.sh`, a `--dry-run` marker file in mock mode blocks a subsequent non-dry-run until deleted.
