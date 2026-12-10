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

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.commons.io.FileUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GravitinoITUtils {
  public static final Logger LOG = LoggerFactory.getLogger(GravitinoITUtils.class);

  private GravitinoITUtils() {
    throw new IllegalStateException("Utility class");
  }

  public static void startGravitinoServer() {
    String gravitinoStartShell = System.getenv("GRAVITINO_HOME") + "/bin/gravitino.sh";

    String krb5Path = System.getProperty("java.security.krb5.conf");
    if (krb5Path != null) {
      LOG.info("java.security.krb5.conf: {}", krb5Path);
      String modifiedGravitinoStartShell =
          System.getenv("GRAVITINO_HOME")
              + String.format("/bin/gravitino_%s.sh", UUID.randomUUID());
      // Replace '/etc/krb5.conf' with the one in the test
      try {
        String content =
            FileUtils.readFileToString(new File(gravitinoStartShell), StandardCharsets.UTF_8);
        content =
            content.replace(
                "#JAVA_OPTS+=\" -Djava.security.krb5.conf=/etc/krb5.conf\"",
                String.format("JAVA_OPTS+=\" -Djava.security.krb5.conf=%s\"", krb5Path));
        File tmp = new File(modifiedGravitinoStartShell);
        FileUtils.write(tmp, content, StandardCharsets.UTF_8);
        tmp.setExecutable(true);
        LOG.info("modifiedGravitinoStartShell content: \n{}", content);
        CommandExecutor.executeCommandLocalHost(
            modifiedGravitinoStartShell + " start", false, ProcessData.TypesOfData.OUTPUT);
      } catch (Exception e) {
        LOG.error("Can replace /etc/krb5.conf with real kerberos configuration", e);
      }
    } else {
      CommandExecutor.executeCommandLocalHost(
          gravitinoStartShell + " start", false, ProcessData.TypesOfData.OUTPUT);
    }
    // Callers wait for the server with a readiness probe, so no fixed sleep is needed here.
  }

  public static void stopGravitinoServer() {
    stopGravitinoServer(System.getenv("GRAVITINO_HOME"));
  }

  /**
   * Stops the Gravitino server of a distribution with its stop script. The script returns once the
   * server process has exited, so no fixed sleep is needed here.
   *
   * @param gravitinoHome the distribution directory
   * @throws IllegalStateException if the stop script fails, for example because the server is still
   *     running
   */
  @VisibleForTesting
  static void stopGravitinoServer(String gravitinoHome) {
    ProcessData process =
        (ProcessData)
            CommandExecutor.executeCommandLocalHost(
                gravitinoHome + "/bin/gravitino.sh stop",
                false,
                ProcessData.TypesOfData.PROCESS_DATA_OBJECT);
    int exitCode = process.getExitCodeValue();
    if (exitCode != CommandExecutor.NORMAL_EXIT) {
      throw new IllegalStateException(
          String.format(
              "Failed to stop the Gravitino server, exit code %d: %s %s",
              exitCode, process.getOutPutStream(false), process.getErrorStream()));
    }
  }

  public static void sleep(long millis, boolean logOutput) {
    if (logOutput && LOG.isInfoEnabled()) {
      LOG.info("Starting sleeping for {} milliseconds ...", millis);
      LOG.info("Caller: {}", Thread.currentThread().getStackTrace()[2]);
    }
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      LOG.error("Exception in sleep() ", e);
    }
    if (logOutput) {
      LOG.info("Finished.");
    }
  }

  public static String genRandomName(String prefix) {
    return prefix + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
  }
}
