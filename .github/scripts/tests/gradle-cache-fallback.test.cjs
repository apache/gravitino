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

const finder = path.resolve(__dirname, '../../actions/restore-default-gradle-cache/find-default-cache.sh');
const prefix = `setup-java-Linux-${process.arch}-gradle-`;
const key = prefix + 'a'.repeat(64);

function lookup(t, ghKey, ghStatus = 0) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gradle-cache-'));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const output = path.join(dir, 'outputs');
  fs.writeFileSync(output, '');
  const result = spawnSync('bash', ['-c', `
    gh() {
      printf '%s\\n' "$@" > "$TEST_ARGS"
      printf '%s\\n' "$TEST_KEY"
      return "$TEST_STATUS"
    }
    source "$1"
  `, 'test', finder], {
    encoding: 'utf8',
    env: {
      ...process.env, GITHUB_REPOSITORY: 'contributor/gravitino', DEFAULT_BRANCH: 'trunk',
      RUNNER_OS: 'Linux', HOME: dir, GITHUB_OUTPUT: output, TEST_ARGS: path.join(dir, 'args'),
      TEST_KEY: ghKey, TEST_STATUS: String(ghStatus),
    },
  });
  assert.equal(result.status, 0, result.stderr);
  assert.deepEqual(fs.readFileSync(path.join(dir, 'args'), 'utf8').trim().split('\n'), [
    'cache', 'list', '--repo', 'contributor/gravitino', '--ref', 'refs/heads/trunk',
    '--key', prefix, '--sort', 'created_at', '--order', 'desc', '--limit', '1',
    '--json', 'key', '--jq', '.[0].key // empty',
  ]);
  return { outputs: fs.readFileSync(output, 'utf8'), dir };
}

test('selects the newest matching default-branch key with setup-java archive paths', (t) => {
  const { outputs, dir } = lookup(t, key);
  assert.equal(outputs, `key=${key}\ngradle-home=${dir}/.gradle\n`);
});

test('leaves Gradle to resolve dependencies when no cache exists', (t) => {
  assert.equal(lookup(t, '').outputs, '');
});

test('leaves Gradle to resolve dependencies if the cache API is unavailable', (t) => {
  assert.equal(lookup(t, '', 1).outputs, '');
});
