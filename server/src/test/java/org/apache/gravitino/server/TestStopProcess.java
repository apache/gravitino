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
package org.apache.gravitino.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Verifies {@code stop_process_and_wait} in {@code bin/common.sh.template} and the {@code stop} and
 * {@code restart} commands of the server scripts that use it.
 */
class TestStopProcess {

  // A process that ignores SIGTERM, so only SIGKILL stops it.
  private static final String IGNORES_SIGTERM = "trap '' TERM; while true; do sleep 0.1; done";

  private final List<Process> processes = new ArrayList<>();

  @TempDir Path dir;

  @AfterEach
  void killProcesses() {
    processes.forEach(Process::destroyForcibly);
  }

  @Test
  void testStopsProcessThatExitsOnSigterm() throws Exception {
    Process process = startProcess("sleep 60");

    long start = System.nanoTime();
    assertEquals(0, runBash("stop_process_and_wait " + process.pid() + " 10").exitCode);

    assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) < 5);
    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
  }

  @Test
  void testKillsProcessThatIgnoresSigterm() throws Exception {
    Process process = startProcess(IGNORES_SIGTERM);

    assertEquals(0, runBash("stop_process_and_wait " + process.pid() + " 1").exitCode);

    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
  }

  @Test
  void testTreatsUnreapedProcessAsStopped() throws Exception {
    // The child's parent execs into a process that never reaps it, so after SIGTERM the child stays
    // a zombie, which "kill -0" still reports as alive.
    Path childPid = dir.resolve("child.pid");
    startProcess("sleep 60 & echo $! > '" + childPid + "'; exec sleep 60");
    String pid = waitForFile(childPid);

    long start = System.nanoTime();
    assertEquals(0, runBash("stop_process_and_wait " + pid + " 10").exitCode);

    assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) < 5);
  }

  @ParameterizedTest
  @CsvSource({
    "gravitino.sh.template, wait_for_gravitino_server_to_die, found_gravitino_server_pid",
    "gravitino-iceberg-rest-server.sh.template, wait_for_iceberg_rest_server_to_die,"
        + " found_iceberg_rest_server_pid",
    "gravitino-lance-rest-server.sh.template, wait_for_lance_rest_server_to_die,"
        + " found_lance_rest_server_pid"
  })
  void testStopSignalsOnlyTheProcessFoundFirst(
      String script, String waitFunction, String findFunction) throws Exception {
    Process stopped = startProcess(IGNORES_SIGTERM);
    Process replacement = startProcess("sleep 60");

    // The first lookup finds the server to stop; later lookups find a server started meanwhile.
    Path lookups = dir.resolve("lookups");
    String findStub =
        String.format(
            "function %s() { if [[ -f '%s' ]]; then echo %d; else touch '%s'; echo %d; fi; }",
            findFunction, lookups, replacement.pid(), lookups, stopped.pid());
    String commands =
        String.join(
            "\n",
            extractFunction(script, waitFunction),
            extractFunction(script, "stop"),
            findStub,
            "stop");

    assertEquals(0, runBash(commands).exitCode);

    assertTrue(stopped.waitFor(5, TimeUnit.SECONDS));
    assertTrue(replacement.isAlive());
  }

  @ParameterizedTest
  @CsvSource({
    "gravitino.sh.template, wait_for_gravitino_server_to_die, found_gravitino_server_pid",
    "gravitino-iceberg-rest-server.sh.template, wait_for_iceberg_rest_server_to_die,"
        + " found_iceberg_rest_server_pid",
    "gravitino-lance-rest-server.sh.template, wait_for_lance_rest_server_to_die,"
        + " found_lance_rest_server_pid"
  })
  void testRestartDoesNotStartWhenStopFails(String script, String waitFunction, String findFunction)
      throws Exception {
    String commands =
        String.join(
            "\n",
            extractFunction(script, waitFunction),
            extractFunction(script, "stop"),
            "function " + findFunction + "() { echo 12345; }",
            "function stop_process_and_wait() { return 1; }",
            "function start() { echo STARTED; }",
            "set -- restart",
            extractCommandDispatch(script));

    BashResult result = runBash(commands);

    assertNotEquals(0, result.exitCode, result.output);
    assertTrue(result.output.contains("did not stop"), result.output);
    assertFalse(result.output.contains("STARTED"), result.output);
  }

  private Process startProcess(String command) throws IOException {
    Process process = new ProcessBuilder("bash", "-c", command).start();
    processes.add(process);
    return process;
  }

  private static String waitForFile(Path file) throws Exception {
    for (int attempt = 0; attempt < 50; attempt++) {
      if (Files.exists(file)) {
        String content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim();
        if (!content.isEmpty()) {
          return content;
        }
      }
      Thread.sleep(100);
    }
    throw new AssertionError(file + " was not written");
  }

  private static String readScript(String script) throws IOException {
    return new String(
        Files.readAllBytes(TestLog4j2RollingConfiguration.rootDir().resolve("bin/" + script)),
        StandardCharsets.UTF_8);
  }

  private static String extractFunction(String script, String name) throws IOException {
    return extract(script, "function " + name + "\\(\\) \\{\\n.*?\\n\\}\\n");
  }

  private static String extractCommandDispatch(String script) throws IOException {
    return extract(script, "case \"\\$\\{1\\}\" in\\n.*?\\nesac");
  }

  private static String extract(String script, String regex) throws IOException {
    Matcher matcher = Pattern.compile(regex, Pattern.DOTALL).matcher(readScript(script));
    assertTrue(matcher.find(), regex + " not found in " + script);
    return matcher.group();
  }

  private BashResult runBash(String commands) throws Exception {
    ProcessBuilder builder =
        new ProcessBuilder("bash", "-c", ". \"${COMMON_SH}\" > /dev/null && " + commands);
    builder.redirectErrorStream(true);
    Map<String, String> env = builder.environment();
    env.put(
        "COMMON_SH",
        TestLog4j2RollingConfiguration.rootDir().resolve("bin/common.sh.template").toString());
    env.put("GRAVITINO_HOME", dir.toString());
    env.put("GRAVITINO_CONF_DIR", dir.resolve("conf").toString());
    env.put("GRAVITINO_LOG_DIR", dir.toString());
    env.put("GRAVITINO_VERSION", "test");

    Process process = builder.start();
    String output;
    try (InputStream input = process.getInputStream()) {
      ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      input.transferTo(buffer);
      output = buffer.toString(StandardCharsets.UTF_8);
    }
    assertTrue(process.waitFor(60, TimeUnit.SECONDS), "bash timed out: " + output);
    return new BashResult(process.exitValue(), output);
  }

  private static final class BashResult {
    private final int exitCode;
    private final String output;

    private BashResult(int exitCode, String output) {
      this.exitCode = exitCode;
      this.output = output;
    }
  }
}
