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

const gradlewSource = path.resolve(__dirname, '../../../gradlew');

function setupFixture(t, { version = '8.14.9', curlBehavior = 'ok', cachedTag = null, cachedContent = 'cached-jar' } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gradlew-cache-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));

  const repo = path.join(dir, 'repo');
  const binDir = path.join(dir, 'bin');
  const gradleHome = path.join(dir, 'gradle-home');
  fs.mkdirSync(path.join(repo, 'gradle/wrapper'), { recursive: true });
  fs.mkdirSync(path.join(repo, 'subdir'), { recursive: true });
  fs.mkdirSync(binDir, { recursive: true });

  fs.copyFileSync(gradlewSource, path.join(repo, 'gradlew'));
  fs.chmodSync(path.join(repo, 'gradlew'), 0o755);
  fs.writeFileSync(
    path.join(repo, 'gradle/wrapper/gradle-wrapper.properties'),
    `distributionUrl=https\\://services.gradle.org/distributions/gradle-${version}-bin.zip\n`
  );

  if (cachedTag) {
    fs.mkdirSync(path.join(gradleHome, 'wrapper'), { recursive: true });
    fs.writeFileSync(path.join(gradleHome, 'wrapper', `gradle-wrapper-${cachedTag}.jar`), cachedContent);
  }

  const curlLog = path.join(dir, 'curl.log');
  const javaLog = path.join(dir, 'java.log');

  fs.writeFileSync(path.join(binDir, 'curl'), `#!/bin/sh
echo "$*" >> "${curlLog}"
out=""
prev=""
for arg in "$@"; do
  if [ "$prev" = "-o" ]; then
    out="$arg"
    break
  fi
  prev="$arg"
done
case "${curlBehavior}" in
  ok)
    printf 'downloaded-jar' > "$out"
    exit 0
    ;;
  fail)
    printf '<html>503 Service Unavailable</html>' > "$out"
    exit 22
    ;;
  empty)
    : > "$out"
    exit 0
    ;;
esac
`, { mode: 0o755 });

  fs.writeFileSync(path.join(binDir, 'java'), `#!/bin/sh
echo "$*" >> "${javaLog}"
exit 0
`, { mode: 0o755 });

  return { dir, repo, binDir, gradleHome, curlLog, javaLog };
}

function runGradlew(fixture, { cwd = fixture.repo } = {}) {
  return spawnSync(path.join(fixture.repo, 'gradlew'), ['--version'], {
    cwd,
    encoding: 'utf8',
    env: {
      ...process.env,
      JAVA_HOME: '',
      GRADLE_USER_HOME: fixture.gradleHome,
      PATH: `${fixture.binDir}:${process.env.PATH}`,
    },
  });
}

test('downloads gradle-wrapper.jar with fail/retry flags and populates GRADLE_USER_HOME cache', (t) => {
  const fixture = setupFixture(t, { version: '8.14.9' });
  const result = runGradlew(fixture);
  assert.equal(result.status, 0, result.stderr);

  const wrapperJar = path.join(fixture.repo, 'gradle/wrapper/gradle-wrapper.jar');
  const cachedJar = path.join(fixture.gradleHome, 'wrapper/gradle-wrapper-v8.14.9.jar');
  assert.equal(fs.readFileSync(wrapperJar, 'utf8'), 'downloaded-jar');
  assert.equal(fs.readFileSync(cachedJar, 'utf8'), 'downloaded-jar');

  const curlArgs = fs.readFileSync(fixture.curlLog, 'utf8');
  assert.match(curlArgs, /-fsSL/);
  assert.match(curlArgs, /--retry 5/);
  assert.match(curlArgs, /--retry-delay 2/);
  assert.match(curlArgs, /v8\.14\.9\/gradle\/wrapper\/gradle-wrapper\.jar/);
  assert.ok(fs.existsSync(fixture.javaLog));
});

test('reuses cached gradle-wrapper.jar from GRADLE_USER_HOME without calling curl', (t) => {
  const fixture = setupFixture(t, { version: '8.14.9', cachedTag: 'v8.14.9', cachedContent: 'cached-8.14.9' });
  const result = runGradlew(fixture);
  assert.equal(result.status, 0, result.stderr);

  const wrapperJar = path.join(fixture.repo, 'gradle/wrapper/gradle-wrapper.jar');
  assert.equal(fs.readFileSync(wrapperJar, 'utf8'), 'cached-8.14.9');
  assert.equal(fs.existsSync(fixture.curlLog), false, 'curl should not be invoked on cache hit');
  assert.ok(fs.existsSync(fixture.javaLog));
});

test('ignores cached wrapper jar from a different Gradle version', (t) => {
  const fixture = setupFixture(t, { version: '8.14.9', cachedTag: 'v8.2.0', cachedContent: 'cached-8.2.0' });
  const result = runGradlew(fixture);
  assert.equal(result.status, 0, result.stderr);

  const wrapperJar = path.join(fixture.repo, 'gradle/wrapper/gradle-wrapper.jar');
  const newCachedJar = path.join(fixture.gradleHome, 'wrapper/gradle-wrapper-v8.14.9.jar');
  assert.equal(fs.readFileSync(wrapperJar, 'utf8'), 'downloaded-jar');
  assert.equal(fs.readFileSync(newCachedJar, 'utf8'), 'downloaded-jar');
  assert.ok(fs.existsSync(fixture.curlLog));
});

test('fails cleanly without leaving a corrupt jar when curl returns an error', (t) => {
  const fixture = setupFixture(t, { version: '8.2', curlBehavior: 'fail' });
  const result = runGradlew(fixture);
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /Failed to download.*v8\.2\.0\/gradle\/wrapper\/gradle-wrapper\.jar/);

  const wrapperDir = path.join(fixture.repo, 'gradle/wrapper');
  assert.deepEqual(
    fs.readdirSync(wrapperDir).filter(name => name.startsWith('gradle-wrapper.jar')),
    []
  );
  assert.equal(fs.existsSync(path.join(fixture.gradleHome, 'wrapper')), false);
  assert.equal(fs.existsSync(fixture.javaLog), false);
});

test('works when invoked from a subdirectory', (t) => {
  const fixture = setupFixture(t, { version: '8.14.9', cachedTag: 'v8.14.9', cachedContent: 'cached-subdir' });
  const result = runGradlew(fixture, { cwd: path.join(fixture.repo, 'subdir') });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(
    fs.readFileSync(path.join(fixture.repo, 'gradle/wrapper/gradle-wrapper.jar'), 'utf8'),
    'cached-subdir'
  );
});
