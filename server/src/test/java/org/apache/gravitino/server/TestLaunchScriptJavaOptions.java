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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.CopyOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Verifies the JVM options each launch script in {@code bin/} passes to {@code java}, for the Java
 * versions the scripts accept and reject. A fake {@code java} reports the version under test and
 * records its arguments, so no real JDK of that version is needed.
 */
class TestLaunchScriptJavaOptions {

  private static final List<String> SCRIPTS =
      List.of(
          "gravitino",
          "gravitino-iceberg-rest-server",
          "gravitino-lance-rest-server",
          "gravitino-optimizer");

  private static final String JAVA_17 = "17.0.13";

  private static final CopyOption REPLACE = StandardCopyOption.REPLACE_EXISTING;

  @TempDir Path dir;

  @ParameterizedTest(name = "{0} on Java {1}")
  @MethodSource("newerRuntimes")
  void testNewerJavaGetsTheSameOptionsAsJava17(String script, String version) throws Exception {
    List<String> java17 = launch(script, JAVA_17);
    int nio = java17.indexOf("java.base/java.nio=ALL-UNNAMED");
    assertTrue(nio > 0, "Arrow needs java.nio opened: " + java17);
    assertEquals("--add-opens", java17.get(nio - 1));
    assertTrue(java17.contains("-Dlaunch.script.test=preserved"), java17.toString());

    assertEquals(java17, launch(script, version));
  }

  @ParameterizedTest(name = "{0} rejects Java {1}")
  @MethodSource("olderRuntimes")
  void testOlderJavaIsRejectedBeforeLaunch(String script, String version) throws Exception {
    Path arguments = dir.resolve("java-arguments");
    Path output = dir.resolve("output");

    assertEquals(1, run(script, version));

    assertFalse(Files.exists(arguments), "java was started");
    String log = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
    assertTrue(log.contains("requires Java 17 or newer"), log);
  }

  /** Runs the script with a fake {@code java} of the given version and returns its arguments. */
  private List<String> launch(String script, String version) throws Exception {
    Path output = dir.resolve("output");
    int exitCode = run(script, version);
    String log = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
    assertEquals(0, exitCode, log);
    return Files.readAllLines(dir.resolve("java-arguments"), StandardCharsets.UTF_8);
  }

  private int run(String script, String version) throws Exception {
    Path home = dir.resolve("home");
    Path bin = Files.createDirectories(home.resolve("bin"));
    Path source = TestLog4j2RollingConfiguration.rootDir().resolve("bin");
    Files.copy(source.resolve("common.sh.template"), bin.resolve("common.sh"), REPLACE);
    Path launcher = bin.resolve(script + ".sh");
    Files.copy(source.resolve(script + ".sh.template"), launcher, REPLACE);
    // The optimizer reads its shared class path from a file generated at package time.
    Path optimizer = Files.createDirectories(home.resolve("optimizer"));
    Files.write(
        optimizer.resolve("env.sh"),
        "GRAVITINO_CLASSPATH=\"${GRAVITINO_HOME}/libs/test.jar\"\n"
            .getBytes(StandardCharsets.UTF_8));

    Path java = Files.createDirectories(dir.resolve("jdk/bin")).resolve("java");
    Files.write(
        java,
        ("#!/bin/bash\n"
                + "if [[ \"$1\" == \"-version\" ]]; then\n"
                + "  echo \"openjdk version \\\"${TEST_JAVA_VERSION}\\\" 2026-01-01\" >&2\n"
                + "  exit 0\n"
                + "fi\n"
                + "printf '%s\\n' \"$@\" > \"${JAVA_ARGUMENTS_FILE}\"\n")
            .getBytes(StandardCharsets.UTF_8));
    assertTrue(java.toFile().setExecutable(true));

    Path arguments = dir.resolve("java-arguments");
    Files.deleteIfExists(arguments);
    Path output = dir.resolve("output");

    // The optimizer passes its arguments to OptimizerCmd; the servers take a command.
    String command = script.equals("gravitino-optimizer") ? "--help" : "run";
    ProcessBuilder builder = new ProcessBuilder("bash", launcher.toString(), command);
    Map<String, String> env = builder.environment();
    env.keySet()
        .removeIf(
            name ->
                name.startsWith("GRAVITINO_")
                    || name.equals("JAVA_RUNNER")
                    || name.equals("JAVA_OPTS"));
    env.put("JAVA_HOME", dir.resolve("jdk").toString());
    env.put("TEST_JAVA_VERSION", version);
    env.put("JAVA_ARGUMENTS_FILE", arguments.toString());
    env.put("JAVA_OPTS", "-Dlaunch.script.test=preserved");
    env.put("GRAVITINO_HOME", home.toString());
    env.put("GRAVITINO_VERSION", "test");
    Process process = builder.redirectErrorStream(true).redirectOutput(output.toFile()).start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Launch script timed out: " + script);
      return process.exitValue();
    } finally {
      process.destroyForcibly();
    }
  }

  private static Stream<Arguments> newerRuntimes() {
    // Version strings as "java -version" prints them, including a GA release without a dot.
    return runtimes("21", "21.0.13.1", "25", "25-ea");
  }

  private static Stream<Arguments> olderRuntimes() {
    return runtimes("1.8.0_402", "11.0.22", "16.0.2");
  }

  private static Stream<Arguments> runtimes(String... versions) {
    return SCRIPTS.stream()
        .flatMap(script -> Stream.of(versions).map(version -> Arguments.of(script, version)));
  }
}
