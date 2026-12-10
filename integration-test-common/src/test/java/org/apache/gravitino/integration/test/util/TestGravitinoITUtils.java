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
package org.apache.gravitino.integration.test.util;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestGravitinoITUtils {

  @TempDir Path home;

  @Test
  void testStopSucceedsWhenScriptSucceeds() throws IOException {
    writeStopScript("echo 'Gravitino Server stop'; exit 0");

    Assertions.assertDoesNotThrow(() -> GravitinoITUtils.stopGravitinoServer(home.toString()));
  }

  @Test
  void testStopFailsWhenScriptFails() throws IOException {
    writeStopScript("echo 'Gravitino Server did not stop'; exit 1");

    IllegalStateException exception =
        Assertions.assertThrows(
            IllegalStateException.class,
            () -> GravitinoITUtils.stopGravitinoServer(home.toString()));
    Assertions.assertTrue(exception.getMessage().contains("did not stop"), exception.getMessage());
  }

  private void writeStopScript(String body) throws IOException {
    Path script = home.resolve("bin").resolve("gravitino.sh");
    Files.createDirectories(script.getParent());
    Files.write(script, ("#!/bin/bash\n" + body + "\n").getBytes(StandardCharsets.UTF_8));
    Assertions.assertTrue(script.toFile().setExecutable(true));
  }
}
