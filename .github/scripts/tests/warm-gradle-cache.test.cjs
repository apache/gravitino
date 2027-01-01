/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
'use strict';

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const warm = path.resolve(__dirname, '../../../dev/ci/gradle-cache/warm.sh');
const lookup = fs.readFileSync(path.resolve(__dirname, '../../actions/lookup-warm-gradle-cache/action.yml'), 'utf8');

test('looks up the exact verified key across branches before accepting a prefix match', () => {
  const [exact, fallback] = lookup.split(/^    - /m).slice(1);
  assert.doesNotMatch(exact, /restore-keys:/, 'a branch prefix can hide a default-branch exact hit');
  assert.match(exact, /lookup-only: true/);
  assert.match(fallback, /if: steps\.exact\.outputs\.cache-hit != 'true'/);
  assert.match(fallback, /key: \$\{\{ steps\.exact\.outputs\.cache-primary-key \}\}/);
  assert.match(fallback, /restore-keys: \|\s+verified-gradle-/);
});

const setup = fs.readFileSync(path.resolve(__dirname, '../../actions/setup-java-with-cache/action.yml'), 'utf8');
const [warmLookup, java, legacyKey, legacy, verified, fallback] = setup.split(/^    - /m).slice(1);

test('fork Gradle jobs only read caches, including on a cold miss', () => {
  assert.ok(java.includes("(!github.event.repository.fork || inputs.cache != 'gradle') && inputs.cache || ''"));
  assert.doesNotMatch(setup, /uses: actions\/cache(?:\/save)?@/);
  for (const step of [legacy, verified]) {
    assert.match(step, /uses: actions\/cache\/restore@/);
    assert.doesNotMatch(step, /restore-keys:/);
  }
});

test('prefer verified exact, setup-java exact, verified prefix, then default branch', () => {
  const condition = step => step.match(/^ +if: (.+)$/m)[1];
  const fork = "github.event.repository.fork && inputs.cache == 'gradle'";
  const legacyMiss = "steps.legacy.outputs.cache-hit != 'true'";
  assert.equal(condition(warmLookup), fork);
  assert.equal(condition(legacyKey), fork + " && steps.warm.outputs.cache-hit != 'true'");
  assert.equal(condition(legacy), "steps.legacy-key.outputs.key != ''");
  assert.equal(condition(verified), "steps.warm.outputs.matched-key != '' && " + legacyMiss);
  assert.match(verified, /key: .*steps\.warm\.outputs\.matched-key/);
  assert.equal(
    condition(fallback),
    "inputs.cache == 'gradle' && ((github.event.repository.fork && " +
      legacyMiss +
      " && steps.verified.outputs.cache-hit != 'true') || (!github.event.repository.fork && steps.java.outputs.cache-hit != 'true'))"
  );
  assert.match(fallback, /uses: .*restore-default-gradle-cache/);
});

test('restore setup-java v4 archives with the original key and absolute paths', (t) => {
  const patterns = legacyKey.match(/hashFiles\((.+)\)/)[1].split(', ');
  assert.deepEqual(patterns, [
    "'**/*.gradle*'", "'**/gradle-wrapper.properties'", "'buildSrc/**/Versions.kt'",
    "'buildSrc/**/Dependencies.kt'", "'gradle/*.versions.toml'", "'**/versions.properties'",
  ]);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'setup-java-cache-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const output = path.join(dir, 'outputs');
  const hash = 'a'.repeat(64);
  const result = spawnSync('bash', ['-e', '-c', legacyKey.split('run: |')[1]], {
    encoding: 'utf8',
    env: { ...process.env, HOME: dir, RUNNER_OS: 'Linux', FILE_HASH: hash, GITHUB_OUTPUT: output },
  });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(fs.readFileSync(output, 'utf8'),
    `key=setup-java-Linux-${process.arch}-gradle-${hash}\ngradle-home=${dir}/.gradle\n`);
  assert.match(legacy, /key: .*steps\.legacy-key\.outputs\.key/);
  assert.match(legacy, /gradle-home }}\/caches\s+.*gradle-home }}\/wrapper/);
});

test('new verified archives start cold even when setup-java or older verified caches exist', () => {
  const workflow = fs.readFileSync(path.resolve(__dirname, '../../workflows/warm-gradle-cache.yml'), 'utf8');
  const producer = workflow.split(/^  restore-and-build:/m)[0];
  const steps = producer.split(/^      - /m);
  const lookupStep = steps.find(step => step.includes('uses: ./.github/actions/lookup-warm-gradle-cache'));
  assert.match(lookupStep, /allow-prefix: 'false'/);
  assert.match(lookup, /if: [^\n]*inputs\.allow-prefix == 'true'/);
  assert.doesNotMatch(producer, /uses: (actions\/cache(?:\/restore)?@|\.\/\.github\/actions\/(?:restore-default-gradle-cache|setup-java-with-cache))/);
  const java = steps.find(step => step.includes('uses: actions/setup-java@'));
  assert.ok(java);
  assert.doesNotMatch(java, /\bcache:/);
  for (const operation of ['bash dev/ci/gradle-cache/warm.sh', 'uses: actions/cache/save@']) {
    const step = steps.find(step => step.includes(operation));
    assert.match(step, /if: steps\.warm\.outputs\.cache-hit != 'true'/);
  }
});

test('includes gradle.properties in the verified cache key', () => {
  assert.match(lookup, /hashFiles\([^)]*'\*\*\/gradle\.properties'/);
});

function runWarmup(t, { omit = '', offline = false, arch = 'X64' } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'warm-gradle-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const repo = path.join(dir, 'repo');
  fs.mkdirSync(path.join(repo, 'gradle/wrapper'), { recursive: true });
  fs.writeFileSync(path.join(repo, 'gradle/wrapper/.gitkeep'), '');
  fs.writeFileSync(path.join(repo, 'gradlew'), `#!/usr/bin/env bash
set -eu
[[ "$1" != --stop ]] || exit 0
args=" $* "
[[ "$args" == *" --no-build-cache "* ]] || exit 1
[[ "$args" == *" -PskipWeb=true "* ]] || exit 1
expected_toolchains="JAVA_HOME_24_$RUNNER_ARCH,JAVA_HOME_25_$RUNNER_ARCH"
[[ "$args" == *" -Porg.gradle.java.installations.fromEnv=$expected_toolchains "* ]] || {
  echo "Expected Gradle to use $expected_toolchains, got:$args" >&2
  exit 1
}
if [[ "$args" == *" compileDistribution "* ]]; then
  [[ "$args" == *" warmGradleDependencies "* ]] || exit 1
  [[ "$args" == *" -x test "* ]] || exit 1
  task=distribution
else
  [[ "$args" == *" -PscalaVersion=2.13 "* ]] || exit 1
  [[ "$args" == *" :spark-connector:spark-3.5:testClasses "* ]] || exit 1
  task=spark
fi
if [[ "$args" == *" --offline "* ]]; then
  [[ ! -e build-output ]] || exit 1
  [[ ! -e "$GRADLE_USER_HOME/caches/build-cache-1" ]] || exit 1
  [[ -f gradle/wrapper/gradle-wrapper.jar ]] || exit 1
  [[ -f "$GRADLE_USER_HOME/wrapper/distribution" ]] || exit 1
  [[ "$args" == *" -Dmaven.repo.local=$RUNNER_TEMP/"* ]] || exit 1
  [[ -f "$GRADLE_USER_HOME/caches/modules-2/$task" ]] || exit 19
  echo "$task offline"
else
  mkdir -p "$GRADLE_USER_HOME"/{caches/modules-2,wrapper}
  touch gradle/wrapper/gradle-wrapper.jar build-output "$GRADLE_USER_HOME/caches/build-cache-1"
  touch "$GRADLE_USER_HOME/wrapper/distribution"
  [[ "$OMIT" == "$task" ]] || touch "$GRADLE_USER_HOME/caches/modules-2/$task"
fi
`, { mode: 0o755 });
  for (const args of [['init', '-q'], ['add', '.'], ['-c', 'user.name=Test', '-c',
    'user.email=test@example.org', '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture']]) {
    const git = spawnSync('git', args, { cwd: repo, encoding: 'utf8' });
    assert.equal(git.status, 0, git.stderr);
  }
  const gradleHome = path.join(dir, 'gradle');
  if (offline) {
    fs.mkdirSync(path.join(gradleHome, 'caches/modules-2'), { recursive: true });
    fs.mkdirSync(path.join(gradleHome, 'wrapper'), { recursive: true });
    fs.writeFileSync(path.join(gradleHome, 'wrapper/distribution'), '');
    if (omit !== 'wrapper') fs.writeFileSync(path.join(gradleHome, 'wrapper/gradle-wrapper.jar'), '');
    for (const task of ['distribution', 'spark'].filter(task => task !== omit)) {
      fs.writeFileSync(path.join(gradleHome, 'caches/modules-2', task), '');
    }
  }
  const result = spawnSync('bash', offline ? [warm, '--offline'] : [warm], {
    cwd: repo, encoding: 'utf8',
    env: {
      ...process.env, RUNNER_ARCH: arch, RUNNER_TEMP: dir, GRADLE_USER_HOME: gradleHome, OMIT: omit,
    },
  });
  return { ...result, dir, repo, gradleHome };
}

for (const arch of ['X64', 'ARM64']) {
  test(`rebuilds both CI variants offline using only the archive paths on ${arch}`, (t) => {
    const result = runWarmup(t, { arch });
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /distribution offline\nspark offline/);
    assert.deepEqual(fs.readdirSync(result.dir).filter(entry => entry.startsWith('verify-gradle-')), []);
    assert.ok(fs.existsSync(path.join(result.gradleHome, 'caches/modules-2/distribution')));
    assert.ok(fs.existsSync(path.join(result.gradleHome, 'caches/modules-2/spark')));
    assert.ok(fs.existsSync(path.join(result.gradleHome, 'wrapper/gradle-wrapper.jar')));
    const worktrees = spawnSync('git', ['worktree', 'list', '--porcelain'], { cwd: result.repo, encoding: 'utf8' });
    assert.equal(worktrees.status, 0, worktrees.stderr);
    assert.equal(worktrees.stdout.match(/^worktree /gm).length, 1);
  });
}

for (const variant of ['distribution', 'spark']) {
  test(`rejects a cache missing a dependency of the ${variant} build`, (t) => {
    assert.equal(runWarmup(t, { omit: variant }).status, 19);
  });
}

test('a fresh runner can verify a restored cache without warming it', (t) => {
  const result = runWarmup(t, { offline: true });
  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /distribution offline\nspark offline/);
});

test('a fresh runner fails when its restored archive is incomplete', (t) => {
  assert.equal(runWarmup(t, { omit: 'spark', offline: true }).status, 19);
});

test('an archive missing the wrapper JAR fails before starting Gradle offline', (t) => {
  const result = runWarmup(t, { omit: 'wrapper', offline: true });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /gradle-wrapper\.jar/);
  assert.doesNotMatch(result.stdout, /distribution offline/);
});
