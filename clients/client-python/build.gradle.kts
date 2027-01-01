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
import io.github.piyushroshan.python.VenvTask
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

plugins {
  id("io.github.piyushroshan.python-gradle-miniforge-plugin") version "1.0.0"
}

pythonPlugin {
  pythonVersion.set(project.rootProject.extra["pythonVersion"].toString())
}

fun deleteCacheDir(targetDir: String) {
  project.fileTree(project.projectDir).matching {
    include("**/$targetDir/**")
  }.forEach { file ->
    val targetDirPath = file.path.substring(0, file.path.lastIndexOf(targetDir) + targetDir.length)
    project.file(targetDirPath).deleteRecursively()
  }
}


fun waitForServerIsReady(host: String = "http://localhost", port: Int = 8090, timeout: Long = 30000) {
  val startTime = System.currentTimeMillis()
  var exception: java.lang.Exception?
  val urlString = "$host:$port/metrics"
  val successPattern = Regex("\"version\"\\s*:")

  println("Waiting for server to be ready at $urlString (timeout: ${timeout / 1000}s)...")
  while (true) {
    try {
      val url = URL(urlString)
      val connection = url.openConnection() as HttpURLConnection
      connection.requestMethod = "GET"
      connection.connectTimeout = 1000
      connection.readTimeout = 1000

      val responseCode = connection.responseCode
      if (responseCode == 200) {
        val response = connection.inputStream.bufferedReader().use { it.readText() }
        if (successPattern.containsMatchIn(response)) {
          val duration = System.currentTimeMillis() - startTime
          println("\nServer is ready! Took ${duration / 1000.0} seconds.")
          return  // If this succeeds, the API is up and running
        } else {
          exception = RuntimeException("API returned unexpected response: $response")
        }
      } else {
        exception = RuntimeException("Received non-200 response code: $responseCode")
      }
    } catch (e: Exception) {
      // API is not available yet, continue to wait
      exception = e
    }

    if (System.currentTimeMillis() - startTime > timeout) {
      throw RuntimeException("Timed out waiting for API to be available", exception)
    }

    // Print a dot to indicate waiting
    print(".")
    System.out.flush() // Ensure the dot is printed immediately
    Thread.sleep(500)  // Wait for 0.5 second before checking again
  }
}

fun gravitinoServer(operation: String) {
    val process = ProcessBuilder("${project.rootDir.path}/distribution/package/bin/gravitino.sh", operation).start()
    val exitCode = process.waitFor()
    if (exitCode == 0) {
      val currentContext = process.inputStream.bufferedReader().readText()
      if (operation == "start") {
        waitForServerIsReady()
      }
      println("Gravitino server status: $currentContext")
    } else {
      println("Gravitino server execution failed with exit code $exitCode")
    }
}

fun generatePypiProjectHomePage() {
  try {
    val inputFile = file("${project.rootDir}/docs/how-to-use-python-client.md")
    val outputFile = file("README.md")

    // Copy the contents of the how-to-use-python-client.md file to the README.md file for PyPi
    // release, remove the front matter as PyPi doesn't support README file contains front
    // matter.
    val lines = inputFile.readLines()
    var skipFrontMatterHead = false
    var skipFrontMatterEnd = false
    for (line in lines) {
      if (line.trim() == "---") {
        if (!skipFrontMatterHead) {
          skipFrontMatterHead = true
          continue
        } else if (!skipFrontMatterEnd) {
          skipFrontMatterEnd = true
          continue
        }
      }
      if (skipFrontMatterHead && skipFrontMatterEnd) {
        outputFile.appendText(line + "\n")
      }
    }

    // Because the README.md file is generated from the how-to-use-python-client.md file, the
    // relative path of the images in the how-to-use-python-client.md file is incorrect. We need
    // to fix the relative path of the images/markdown to the absolute path.
    val content = outputFile.readText()
    val docsUrl = "https://gravitino.apache.org/docs/latest"

    // Use regular expression to match the `[](./a/b/c.md?language=python)` or `[](./a/b/c.md#arg1)` link in the content
    // Convert `[](./a/b/c.md?language=python)` to `[](https://gravitino.apache.org/docs/latest/a/b/c/language=python)`
    val patternDocs = Regex("""(?<!!)\[([^\]]+)]\(\.\/([^)]+)\.md([?#][^)]+)?\)""")
    val contentUpdateDocs = patternDocs.replace(content) { matchResult ->
      val text = matchResult.groupValues[1]
      val path = matchResult.groupValues[2]
      val params = matchResult.groupValues[3]
      "[$text]($docsUrl/$path/$params)"
    }

    // Use regular expression to match the `![](./a/b/c.png)` link in the content
    // Convert `![](./a/b/c.png)` to `[](https://github.com/apache/gravitino/blob/main/docs/a/b/c.png?raw=true)`
    val assertUrl = "https://github.com/apache/gravitino/blob/main/docs"
    val patternImage = """!\[([^\]]+)]\(\./assets/([^)]+)\)""".toRegex()
    val contentUpdateImage = patternImage.replace(contentUpdateDocs) { matchResult ->
      val altText = matchResult.groupValues[1]
      val fileName = matchResult.groupValues[2]
      "![${altText}]($assertUrl/assets/$fileName?raw=true)"
    }

    val readmeFile = file("README.md")
    readmeFile.writeText(contentUpdateImage)
  } catch (e: Exception) {
    throw GradleException("Failed to generate client-python/README.md.")
  }
}

val SAFE_LANCE_RAY_PYTHON_VERSION_REGEX =
  Regex("[A-Za-z0-9](?:[A-Za-z0-9._+-]*[A-Za-z0-9])?")

fun validateLanceRayPythonVersion(pythonVersion: String): String {
  if (!SAFE_LANCE_RAY_PYTHON_VERSION_REGEX.matches(pythonVersion) ||
    pythonVersion.contains("..")
  ) {
    throw GradleException(
      "Invalid pythonVersion '$pythonVersion': must be a single safe path component"
    )
  }
  return pythonVersion
}

fun resolveLanceRayBootstrapEnvDir(buildDir: File, pythonVersion: String): File {
  val safeVersion = validateLanceRayPythonVersion(pythonVersion)
  val normalizedBuildDir = buildDir.toPath().toAbsolutePath().normalize()
  val expectedName = "lance-ray-matrix-python-$safeVersion"
  val bootstrapEnvPath = normalizedBuildDir.resolve(expectedName).normalize()
  if (bootstrapEnvPath.parent != normalizedBuildDir ||
    bootstrapEnvPath.fileName.toString() != expectedName
  ) {
    throw GradleException(
      "Bootstrap environment path '$bootstrapEnvPath' escapes build directory '$normalizedBuildDir'"
    )
  }
  if (Files.isSymbolicLink(bootstrapEnvPath)) {
    throw GradleException(
      "Refusing to use symlinked bootstrap environment path: $bootstrapEnvPath"
    )
  }
  if (Files.exists(bootstrapEnvPath, LinkOption.NOFOLLOW_LINKS)) {
    val realBuildDir = normalizedBuildDir.toRealPath()
    val realBootstrapDir = bootstrapEnvPath.toRealPath()
    if (realBootstrapDir.parent != realBuildDir ||
      realBootstrapDir.fileName.toString() != expectedName
    ) {
      throw GradleException(
        "Bootstrap environment path '$bootstrapEnvPath' resolves outside build directory '$realBuildDir'"
      )
    }
  }
  return bootstrapEnvPath.toFile()
}

fun deletePathNoFollow(target: Path) {
  if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
    return
  }
  Files.walkFileTree(
    target,
    object : SimpleFileVisitor<Path>() {
      override fun visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult {
        Files.delete(file)
        return FileVisitResult.CONTINUE
      }

      override fun postVisitDirectory(dir: Path, exc: IOException?): FileVisitResult {
        if (exc != null) {
          throw exc
        }
        Files.delete(dir)
        return FileVisitResult.CONTINUE
      }
    }
  )
}

val LANCE_RAY_BOOTSTRAP_PROBE_TOKEN = "gravitino-lance-ray-python-ok"
val LANCE_RAY_BOOTSTRAP_PROBE_MARKER = "$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\n"
val LANCE_RAY_BOOTSTRAP_PROBE_CODE =
  "import sys, venv; " +
    "sys.stdout.buffer.write(b\"$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n\"); " +
    "sys.stdout.buffer.flush()"

fun isRunnableLanceRayPython(python: File): Boolean {
  val pythonPath = python.toPath()
  if (!Files.isRegularFile(pythonPath) || !Files.isExecutable(pythonPath)) {
    return false
  }
  val expectedStdout = LANCE_RAY_BOOTSTRAP_PROBE_MARKER.toByteArray(Charsets.US_ASCII)
  val process = try {
    ProcessBuilder(
      python.absolutePath,
      "-c",
      LANCE_RAY_BOOTSTRAP_PROBE_CODE
    )
      .redirectError(ProcessBuilder.Redirect.DISCARD)
      .start()
  } catch (_: IOException) {
    return false
  }
  val capturedStdout = AtomicReference<ByteArray?>(null)
  val stdoutReader = Thread(
    {
      try {
        process.inputStream.use { stream ->
          val collected = ByteArrayOutputStream(expectedStdout.size)
          val buffer = ByteArray(4096)
          var overflowed = false
          while (true) {
            val read = stream.read(buffer)
            if (read < 0) {
              break
            }
            if (!overflowed) {
              val remaining = expectedStdout.size - collected.size()
              if (read <= remaining) {
                collected.write(buffer, 0, read)
              } else {
                overflowed = true
              }
            }
          }
          if (!overflowed) {
            capturedStdout.set(collected.toByteArray())
          }
        }
      } catch (_: IOException) {
        // Process was terminated or stream closed while draining.
      }
    },
    "lance-ray-python-probe-stdout"
  ).apply {
    isDaemon = true
    start()
  }
  var completed = false
  try {
    try {
      process.outputStream.close()
    } catch (_: IOException) {
      // Child may exit before stdin closes; ignore pipe close failures.
    }
    completed = process.waitFor(30, TimeUnit.SECONDS)
    if (!completed) {
      return false
    }
    stdoutReader.join(5_000)
    if (stdoutReader.isAlive) {
      return false
    }
    val stdoutBytes = capturedStdout.get() ?: return false
    return process.exitValue() == 0 && stdoutBytes.contentEquals(expectedStdout)
  } catch (e: InterruptedException) {
    Thread.currentThread().interrupt()
    throw e
  } finally {
    if (!completed) {
      process.destroyForcibly()
    }
    if (!completed || stdoutReader.isAlive) {
      try {
        process.inputStream.close()
      } catch (_: IOException) {
        // Ignore close errors while tearing down an aborted probe.
      }
      if (stdoutReader.isAlive) {
        stdoutReader.interrupt()
      }
    }
    if (!Thread.currentThread().isInterrupted) {
      if (!completed) {
        try {
          process.waitFor(5, TimeUnit.SECONDS)
        } catch (_: InterruptedException) {
          Thread.currentThread().interrupt()
        }
      }
      if (stdoutReader.isAlive && !Thread.currentThread().isInterrupted) {
        try {
          stdoutReader.join(5_000)
        } catch (_: InterruptedException) {
          Thread.currentThread().interrupt()
        }
      }
    }
  }
}

fun ensureLanceRayBootstrapPython(
  buildDir: File,
  pythonVersion: String,
  createEnv: (File, String) -> Unit
): File {
  val bootstrapEnvDir = resolveLanceRayBootstrapEnvDir(buildDir, pythonVersion)
  val bootstrapPython = bootstrapEnvDir.resolve("bin/python")
  if (!isRunnableLanceRayPython(bootstrapPython)) {
    deletePathNoFollow(resolveLanceRayBootstrapEnvDir(buildDir, pythonVersion).toPath())
    createEnv(bootstrapEnvDir, pythonVersion)
    if (!isRunnableLanceRayPython(bootstrapPython)) {
      throw GradleException(
        "Bootstrap Python interpreter is not runnable after setup: $bootstrapPython"
      )
    }
  }
  return bootstrapPython
}

tasks {
  val pipInstall by registering(VenvTask::class) {
    venvExec = "pip"
    args = listOf("install", "-e", ".[dev,http]")
  }

  val black by registering(VenvTask::class) {
    dependsOn(pipInstall)
    venvExec = "black"
    args = listOf("./gravitino", "./tests", "./scripts")
  }

  val pylint by registering(VenvTask::class) {
    dependsOn(pipInstall)
    mustRunAfter(black)
    venvExec = "pylint"
    args = listOf("./gravitino", "./tests", "./scripts")
  }

  register("integrationCoverageReport", VenvTask::class){
    venvExec = "coverage"
    args = listOf("html")
    workingDir = projectDir.resolve("./tests/integration")
  }

  val build by registering(VenvTask::class) {
    dependsOn(pylint)
    venvExec = "python"
    args = listOf("scripts/generate_version.py")
  }

  val stopGravitinoServer by registering {
    doLast {
      gravitinoServer("stop")
    }
  }

  val startGravitinoServer by registering {
    finalizedBy(stopGravitinoServer)
    doLast {
      gravitinoServer("start")
    }
  }

  val integrationTest by registering(VenvTask::class) {
    dependsOn(startGravitinoServer)
    finalizedBy(stopGravitinoServer)
    venvExec = "coverage"
    args = listOf("run", "--branch", "-m", "unittest")
    workingDir = projectDir.resolve("./tests/integration")
    val dockerTest = project.rootProject.extra["dockerTest"] as? Boolean ?: false
    val envMap = mapOf<String, Any>().toMutableMap()
    if (dockerTest) {
      envMap.putAll(mapOf(
        "PYTHON_BUILD_PATH" to project.rootDir.path + "/clients/client-python/build"
      ))
    }
    envMap.putAll(mapOf(
      "PROJECT_VERSION" to project.version,
      "GRAVITINO_HOME" to project.rootDir.path + "/distribution/package",
      "START_EXTERNAL_GRAVITINO" to "true",
      "DOCKER_TEST" to dockerTest.toString(),
      "GRAVITINO_CI_HIVE_DOCKER_IMAGE" to "apache/gravitino-ci:hive-0.1.13",
      "GRAVITINO_OAUTH2_SAMPLE_SERVER" to "datastrato/sample-authorization-server:0.3.0",
      // Set the PYTHONPATH to the client-python directory, make sure the tests can import the
      // modules from the client-python directory.
      "PYTHONPATH" to "${project.rootDir.path}/clients/client-python"
    ))
    environment = envMap
  }

  val rayIcebergPythonVersion = project.rootProject.extra["pythonVersion"].toString()
  val rayIcebergOsDir = when {
    org.gradle.internal.os.OperatingSystem.current().isMacOsX -> "MacOSX"
    org.gradle.internal.os.OperatingSystem.current().isLinux -> "Linux"
    else -> throw GradleException("Ray Iceberg IT only supports macOS and Linux")
  }
  val rayIcebergMiniforgeDir =
    project.file("${project.rootDir}/.gradle/python/$rayIcebergOsDir/Miniforge3")
  val rayIcebergCondaExecutable = rayIcebergMiniforgeDir.resolve("bin/conda")
  val rayIcebergEnvDir =
    project.layout.buildDirectory.dir("ray-iceberg-it-env").get().asFile
  val rayIcebergPythonExecutable = rayIcebergEnvDir.resolve("bin/python")

  val rayIcebergDependencies by registering {
    group = "verification"
    description = "Install the dependencies for the Ray Iceberg IT."
    dependsOn("miniforgeSetup")
    doLast {
      if (!rayIcebergPythonExecutable.exists()) {
        project.exec {
          executable = rayIcebergCondaExecutable.absolutePath
          args = listOf(
            "create", "--prefix", rayIcebergEnvDir.absolutePath,
            "python=$rayIcebergPythonVersion", "--yes"
          )
        }
      }
      project.exec {
        executable = rayIcebergPythonExecutable.absolutePath
        workingDir = projectDir
        args = listOf(
          "-m", "pip", "install", "-e", ".", "-r", "requirements-ray-iceberg.txt"
        )
      }
      project.exec {
        executable = rayIcebergPythonExecutable.absolutePath
        workingDir = projectDir
        args = listOf("scripts/generate_version.py")
      }
    }
  }

  register("rayIcebergIT") {
    group = "verification"
    description = "Run the Gravitino Iceberg REST contract test with Ray Data."
    dependsOn(rayIcebergDependencies, startGravitinoServer)
    finalizedBy(stopGravitinoServer)
    doLast {
      project.exec {
        executable = rayIcebergPythonExecutable.absolutePath
        workingDir = projectDir.resolve("./tests/integration")
        environment("PROJECT_VERSION", project.version)
        environment("GRAVITINO_HOME", project.rootDir.path + "/distribution/package")
        environment("START_EXTERNAL_GRAVITINO", "true")
        environment("RAY_ICEBERG_IT_REQUIRED", "true")
        environment("PYTHONPATH", "${project.rootDir.path}/clients/client-python")
        args = listOf("-m", "unittest", "-v", "test_ray_iceberg")
      }
    }
  }

  val unitCoverageReport by registering(VenvTask::class){
    venvExec = "coverage"
    args = listOf("html")
    workingDir = projectDir.resolve("./tests/unittests")
  }

  val unitTests by registering(VenvTask::class) {
    venvExec = "coverage"
    args = listOf("run", "--branch", "-m", "unittest")
    workingDir = projectDir.resolve("./tests/unittests")

    environment = mapOf(
      // Set the PYTHONPATH to the client-python directory, make sure the tests can import the
      // modules from the client-python directory.
      "PYTHONPATH" to "${project.rootDir.path}/clients/client-python"
    )

    finalizedBy(unitCoverageReport)
  }

  // Run tests/integration/test_lance_ray.py against multiple lance-ray
  // versions. Each version is exercised inside its own venv under
  // build/lance-ray-matrix/.venv-<version>/ (cached across runs).
  // Override the matrix with `-PlanceRayVersions=0.4.2=0.7.5,0.3.0=0.7.5`,
  // where each entry pairs a lance-ray version with the lance-namespace
  // client it is tested against.
  // Override the bootstrap interpreter with `-PlanceRayPython=/path/to/python`.
  register("lanceRayMatrixTest") {
    group = "verification"
    description =
      "Run tests/integration/test_lance_ray.py against multiple lance-ray " +
        "versions. Override with -PlanceRayVersions=<csv>, where each entry " +
        "is <lance-ray-version>=<lance-namespace-version> (default: tracks " +
        "docs/lance-rest-integration.md Compatibility Matrix)."

    val versions = project.findProperty("lanceRayVersions") as? String
    val keepGoing = project.hasProperty("lanceRayKeepGoing")
    // Bootstrap interpreter resolution (lowest to highest priority):
    //   1. system `python3` on PATH (fallback on unsupported OSes)
    //   2. miniforge managed Python matching `pythonVersion` (reuses the
    //      plugin's conda env if present, otherwise creates a dedicated
    //      bootstrap env via `miniforgeSetup` without triggering `envSetup`'s
    //      full dev-dependency install and lint pipeline)
    //   3. `-PlanceRayPython=/path/to/python` explicit override.
    //
    // The matrix script creates per-version venvs from this interpreter, so
    // its Python version is the version pip enforces against `lance-ray`'s
    // `Requires-Python` constraint.
    val explicitPython =
      (project.findProperty("lanceRayPython") as? String)?.takeIf { it.isNotBlank() }
    val pythonVersion = if (explicitPython == null) {
      validateLanceRayPythonVersion(project.rootProject.extra["pythonVersion"].toString())
    } else {
      null
    }
    val osDir = when {
      org.gradle.internal.os.OperatingSystem.current().isMacOsX -> "MacOSX"
      org.gradle.internal.os.OperatingSystem.current().isLinux -> "Linux"
      else -> null
    }
    val miniforgeDir = if (explicitPython == null && osDir != null) {
      project.file("${project.rootDir}/.gradle/python/$osDir/Miniforge3")
    } else {
      null
    }
    val condaPython = if (miniforgeDir != null && pythonVersion != null) {
      miniforgeDir.resolve("envs/python-$pythonVersion/bin/python")
    } else {
      null
    }
    val condaExecutable = miniforgeDir?.resolve("bin/conda")
    val buildDirFile = project.layout.buildDirectory.get().asFile

    if (explicitPython == null && osDir != null) {
      dependsOn("miniforgeSetup")
    }

    val script = projectDir.resolve("scripts/run_lance_ray_matrix.py")
    val gravitinoHome = file("${project.rootDir}/distribution/package")

    doLast {
      val pythonExecutable = when {
        explicitPython != null -> explicitPython
        condaPython != null && isRunnableLanceRayPython(condaPython) -> condaPython.absolutePath
        condaExecutable != null && pythonVersion != null -> {
          ensureLanceRayBootstrapPython(buildDirFile, pythonVersion) { envDir, version ->
            project.exec {
              executable = condaExecutable.absolutePath
              args = listOf(
                "create", "--prefix", envDir.absolutePath,
                "python=$version", "--yes"
              )
            }
          }.absolutePath
        }
        else -> "python3"
      }

      gravitinoServer("start")
      try {
        val matrixArgs = mutableListOf(
          pythonExecutable,
          script.absolutePath,
          "--python",
          pythonExecutable,
          "--gravitino-home",
          gravitinoHome.absolutePath,
        )
        if (!versions.isNullOrBlank()) {
          matrixArgs += listOf("--versions", versions)
        }
        if (keepGoing) {
          matrixArgs += "--keep-going"
        }
        val exit = project.exec {
          commandLine(matrixArgs)
          isIgnoreExitValue = true
        }.exitValue
        if (exit != 0) {
          throw GradleException("lance-ray matrix failed with exit code $exit")
        }
      } finally {
        gravitinoServer("stop")
      }
    }
  }

  val testLanceRayBootstrapEnv by registering {
    group = "verification"
    description =
      "Verify lanceRayMatrixTest bootstrap environment validation, probing, and safe cleanup."
    doLast {
      fun expectGradleException(expectedMessage: String, action: () -> Unit) {
        val failure = try {
          action()
          null
        } catch (e: GradleException) {
          e
        }
        check(failure != null) {
          "Expected GradleException containing '$expectedMessage', but action succeeded"
        }
        check(failure.message?.contains(expectedMessage) == true) {
          "Expected GradleException containing '$expectedMessage', got: ${failure.message}"
        }
      }

      val tempRoot = Files.createTempDirectory("lance-ray-bootstrap-test-")
      try {
        val buildDir = tempRoot.resolve("build")
        val existingCache = buildDir.resolve("lance-ray-matrix-python-3.12")
        Files.createDirectories(existingCache)

        val siblingDir = tempRoot.resolve("unrelated")
        Files.createDirectories(siblingDir)
        val markerFile = siblingDir.resolve("keep.txt")
        Files.writeString(markerFile, "keep")

        // With an existing bootstrap cache, an unsafe pythonVersion containing path
        // separators must be rejected before building paths or cleaning up, leaving
        // a sibling directory and its marker file intact.
        val badVersions = listOf(
          "3.12/../../unrelated",
          "../unrelated",
          "/tmp/unrelated",
          "3.12/sub",
          "3.12/",
          "3.12\\..\\unrelated",
          "..",
          ".",
          "",
          " 3.12",
          "3.12 ",
          "3..12",
          ".3.12",
          "3.12.",
          "-3.12",
          "C:3.12",
          "3.12\u0000",
          "3.12\n",
        )
        for (badVersion in badVersions) {
          var created = false
          expectGradleException("single safe path component") {
            ensureLanceRayBootstrapPython(buildDir.toFile(), badVersion) { _, _ ->
              created = true
            }
          }
          check(!created) { "createEnv should not run for invalid version '$badVersion'" }
          check(Files.exists(markerFile) && Files.readString(markerFile) == "keep") {
            "Sibling marker file must survive invalid pythonVersion '$badVersion'"
          }
          check(Files.isDirectory(existingCache)) {
            "Existing bootstrap cache must survive invalid pythonVersion '$badVersion'"
          }
        }

        // Cleanup must refuse a symlinked bootstrap directory pointing to a sibling
        // directory, another directory inside build/, or a nonexistent target.
        deletePathNoFollow(existingCache)
        Files.createSymbolicLink(existingCache, siblingDir)
        var symlinkCreateCalled = false
        expectGradleException("symlinked bootstrap environment path") {
          ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { _, _ ->
            symlinkCreateCalled = true
          }
        }
        check(!symlinkCreateCalled) { "createEnv must not run for symlinked bootstrap dir" }
        check(Files.isSymbolicLink(existingCache)) { "Symlinked bootstrap path must not be removed" }
        check(Files.exists(markerFile) && Files.readString(markerFile) == "keep") {
          "Sibling marker file must survive symlinked bootstrap dir"
        }
        Files.delete(existingCache)

        val internalOtherDir = buildDir.resolve("other-build-dir")
        Files.createDirectories(internalOtherDir)
        val internalMarker = internalOtherDir.resolve("keep.txt")
        Files.writeString(internalMarker, "keep-internal")
        val internalLink = buildDir.resolve("lance-ray-matrix-python-3.11")
        Files.createSymbolicLink(internalLink, internalOtherDir)
        expectGradleException("symlinked bootstrap environment path") {
          ensureLanceRayBootstrapPython(buildDir.toFile(), "3.11") { _, _ -> }
        }
        check(Files.exists(internalMarker) && Files.readString(internalMarker) == "keep-internal") {
          "Internal build target must survive symlinked bootstrap dir"
        }
        Files.delete(internalLink)

        val brokenLink = buildDir.resolve("lance-ray-matrix-python-3.10")
        Files.createSymbolicLink(brokenLink, tempRoot.resolve("does-not-exist"))
        expectGradleException("symlinked bootstrap environment path") {
          ensureLanceRayBootstrapPython(buildDir.toFile(), "3.10") { _, _ -> }
        }
        Files.delete(brokenLink)

        fun writeRunnablePythonStub(target: Path, emitNoisyStderr: Boolean = false) {
          val stderrLine = if (emitNoisyStderr) "printf '\\377\\376\\n' >&2\n" else ""
          Files.writeString(
            target,
            "#!/bin/sh\n" +
              "[ \"\$1\" = \"-c\" ] && [ \"\$2\" = '$LANCE_RAY_BOOTSTRAP_PROBE_CODE' ] || exit 2\n" +
              stderrLine +
              "printf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n'\n"
          )
          check(target.toFile().setExecutable(true, false)) {
            "Failed to mark stub python executable: $target"
          }
        }

        fun createRunnableBootstrapEnv(envDir: File, emitNoisyStderr: Boolean = false) {
          val binDir = envDir.toPath().resolve("bin")
          Files.createDirectories(binDir)
          val realBinary = binDir.resolve("python3.12")
          writeRunnablePythonStub(realBinary, emitNoisyStderr = emitNoisyStderr)
          Files.createSymbolicLink(binDir.resolve("python"), Path.of("python3.12"))
        }

        // Expected behavior: a real partial bootstrap directory under build/ lacking
        // bin/python is removed without following nested symlinks before createEnv runs.
        Files.createDirectories(existingCache.resolve("bin"))
        val staleFile = existingCache.resolve("stale.txt")
        Files.writeString(staleFile, "stale")
        Files.createSymbolicLink(
          existingCache.resolve("bin/python"),
          tempRoot.resolve("deleted-python")
        )
        Files.createSymbolicLink(existingCache.resolve("nested-link"), siblingDir)
        var createCount = 0
        var createdEnvDir: File? = null
        var createdVersion: String? = null
        val createdPython = ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { envDir, version ->
          createCount += 1
          createdEnvDir = envDir
          createdVersion = version
          check(!Files.exists(envDir.toPath(), LinkOption.NOFOLLOW_LINKS)) {
            "Partial bootstrap dir must be deleted before createEnv runs"
          }
          createRunnableBootstrapEnv(envDir)
        }
        check(createCount == 1) { "Expected createEnv to run once, got $createCount" }
        check(createdEnvDir == existingCache.toFile()) { "Unexpected created env dir: $createdEnvDir" }
        check(createdVersion == "3.12") { "Unexpected created version: $createdVersion" }
        check(createdPython == existingCache.resolve("bin/python").toFile()) {
          "Unexpected python path: $createdPython"
        }
        check(!Files.exists(staleFile)) { "Stale file in partial bootstrap dir should be removed" }
        check(Files.exists(markerFile) && Files.readString(markerFile) == "keep") {
          "Sibling marker file must survive nested symlink inside partial bootstrap dir"
        }

        // Expected behavior: an existing valid bootstrap dir (with real conda-style
        // bin/python -> python3.12 symlink) is reused without cleanup or createEnv,
        // even when the interpreter writes undecodable bytes to stderr.
        writeRunnablePythonStub(existingCache.resolve("bin/python3.12"), emitNoisyStderr = true)
        val cacheMarker = existingCache.resolve("cached.txt")
        Files.writeString(cacheMarker, "cached")
        var reuseCreateCalled = false
        val reusedPython = ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { _, _ ->
          reuseCreateCalled = true
        }
        check(!reuseCreateCalled) { "Valid cached bootstrap env should not recreate" }
        check(reusedPython == existingCache.resolve("bin/python").toFile()) {
          "Unexpected reused python path: $reusedPython"
        }
        check(Files.exists(cacheMarker)) { "Valid cached bootstrap env files must be preserved" }

        // A cached bootstrap directory whose bin/python is non-executable, points to a
        // non-executable target, is a directory, exits nonzero, fails to exec, is an
        // empty executable file, or exits zero without emitting the exact ASCII probe
        // marker must be removed via the guarded cleanup path and recreated before reuse.
        val brokenBootstrapCases = listOf<Pair<String, (Path) -> Unit>>(
          "non-executable regular bin/python" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(binPython, "#!/bin/sh\nprintf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n'\n")
            check(binPython.toFile().setExecutable(false, false)) {
              "Failed to clear execute bit on $binPython"
            }
            check(!Files.isExecutable(binPython)) {
              "Expected $binPython to be non-executable"
            }
          },
          "symlink to non-executable python target" to { envDir ->
            val target = envDir.resolve("bin/python3.12")
            Files.writeString(target, "#!/bin/sh\nprintf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n'\n")
            check(target.toFile().setExecutable(false, false)) {
              "Failed to clear execute bit on $target"
            }
            Files.createSymbolicLink(envDir.resolve("bin/python"), Path.of("python3.12"))
            check(!Files.isExecutable(envDir.resolve("bin/python"))) {
              "Expected symlink target $target to be non-executable"
            }
          },
          "0-byte executable bin/python" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.write(binPython, ByteArray(0))
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark 0-byte stub executable: $binPython"
            }
          },
          "executable bin/python exiting zero without probe marker" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(binPython, "#!/bin/sh\nexit 0\n")
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark silent stub executable: $binPython"
            }
          },
          "executable bin/python emitting marker with trailing output" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(
              binPython,
              "#!/bin/sh\nprintf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\nx'\n"
            )
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark trailing-output stub executable: $binPython"
            }
          },
          "executable bin/python flooding stdout past pipe buffer" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(binPython, "#!/bin/sh\ndd if=/dev/zero bs=1024 count=128 2>/dev/null\n")
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark flooding stub executable: $binPython"
            }
          },
          "executable bin/python exiting nonzero" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(
              binPython,
              "#!/bin/sh\nprintf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n'\nexit 1\n"
            )
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark failing stub executable: $binPython"
            }
          },
          "executable bin/python with missing interpreter shebang" to { envDir ->
            val binPython = envDir.resolve("bin/python")
            Files.writeString(binPython, "#!/nonexistent/gravitino-bootstrap-interpreter\n")
            check(binPython.toFile().setExecutable(true, false)) {
              "Failed to mark bad-shebang stub executable: $binPython"
            }
          },
          "directory at bin/python" to { envDir ->
            Files.createDirectories(envDir.resolve("bin/python"))
          }
        )
        for ((caseName, setupBrokenPython) in brokenBootstrapCases) {
          deletePathNoFollow(existingCache)
          Files.createDirectories(existingCache.resolve("bin"))
          val caseStaleFile = existingCache.resolve("stale.txt")
          Files.writeString(caseStaleFile, "stale")
          Files.createSymbolicLink(existingCache.resolve("nested-link"), siblingDir)
          setupBrokenPython(existingCache)

          var rebuildCount = 0
          val rebuiltPython = ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { envDir, _ ->
            rebuildCount += 1
            check(!Files.exists(envDir.toPath(), LinkOption.NOFOLLOW_LINKS)) {
              "Broken bootstrap dir ($caseName) must be deleted before createEnv runs"
            }
            createRunnableBootstrapEnv(envDir)
          }
          check(rebuildCount == 1) {
            "Expected createEnv to run once for $caseName, got $rebuildCount"
          }
          check(rebuiltPython == existingCache.resolve("bin/python").toFile()) {
            "Unexpected rebuilt python path for $caseName: $rebuiltPython"
          }
          check(!Files.exists(caseStaleFile)) {
            "Stale file must be removed when rebuilding $caseName"
          }
          check(Files.exists(markerFile) && Files.readString(markerFile) == "keep") {
            "Sibling marker file must survive guarded cleanup for $caseName"
          }

          var secondCallCreated = false
          ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { _, _ ->
            secondCallCreated = true
          }
          check(!secondCallCreated) {
            "Rebuilt runnable bootstrap env ($caseName) should be reused on retry"
          }
        }

        // If createEnv returns without producing a runnable bin/python, fail fast before
        // returning an unusable interpreter, and allow a subsequent retry to rebuild it.
        deletePathNoFollow(existingCache)
        expectGradleException("not runnable after setup") {
          ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { envDir, _ ->
            val binDir = envDir.toPath().resolve("bin")
            Files.createDirectories(binDir)
            val nonExecPython = binDir.resolve("python")
            Files.writeString(nonExecPython, "#!/bin/sh\nprintf '$LANCE_RAY_BOOTSTRAP_PROBE_TOKEN\\n'\n")
            check(nonExecPython.toFile().setExecutable(false, false)) {
              "Failed to clear execute bit on $nonExecPython"
            }
          }
        }
        var recoveryCount = 0
        ensureLanceRayBootstrapPython(buildDir.toFile(), "3.12") { envDir, _ ->
          recoveryCount += 1
          createRunnableBootstrapEnv(envDir)
        }
        check(recoveryCount == 1) {
          "Retry after failed bootstrap setup should recreate the cache"
        }

        // Expected behavior: valid single-component versions work even when build/ does
        // not yet exist.
        val missingBuildDir = tempRoot.resolve("fresh-build")
        for (validVersion in listOf("3.10", "3.12", "3.12.7", "3.13.0rc1", "3.12-dev")) {
          val resolved = resolveLanceRayBootstrapEnvDir(missingBuildDir.toFile(), validVersion)
          check(resolved.toPath() == missingBuildDir.resolve("lance-ray-matrix-python-$validVersion")) {
            "Unexpected resolved bootstrap dir for '$validVersion': $resolved"
          }
        }
        var freshCreateCalled = false
        ensureLanceRayBootstrapPython(missingBuildDir.toFile(), "3.12") { envDir, _ ->
          freshCreateCalled = true
          createRunnableBootstrapEnv(envDir)
        }
        check(freshCreateCalled) { "Missing build dir should invoke createEnv" }
      } finally {
        deletePathNoFollow(tempRoot)
      }
    }
  }

  register("test", VenvTask::class) {
    val skipUTs = project.hasProperty("skipTests")
    val skipITs = project.hasProperty("skipITs")
    val skipAllTests = skipUTs && skipITs
    if (!skipAllTests) {
      dependsOn(pipInstall, pylint)
      if (!skipUTs) {
        dependsOn(unitTests, testLanceRayBootstrapEnv)
      }
      if (!skipITs) {
        dependsOn(integrationTest)
      }
    }
  }

  register("doc", VenvTask::class) {
    workingDir = projectDir.resolve("./docs")
    venvExec = "make"
    args = listOf("html")
  }

  val distribution by registering(VenvTask::class) {
    dependsOn(build)
    doFirst {
      delete("README.md")
      generatePypiProjectHomePage()
      delete("dist")
      copy {
        into("${project.rootDir}/clients/client-python")
        rename { fileName ->
          fileName.replace(".bin", "")
        }
      }
    }

    venvExec = "python"
    args = listOf("setup.py", "sdist")

    doLast {
      delete("README.md")
    }
  }

  register("coreCompatibilityTest") {
    group = "verification"
    description = "Verify installed core SDK artifacts in isolated Ray dependency environments."
    dependsOn(distribution)
    val serverHome = rootDir.resolve("distribution/package")
    val serverHomeAll = rootDir.resolve("distribution/package-all")
    // compileDistribution cleans both directories, which may contain existing data.
    if (!serverHome.exists() && !serverHomeAll.exists()) {
      dependsOn(":compileDistribution")
    }

    fun interpreter(version: String, property: String): String {
      val explicit = (project.findProperty(property) as? String)?.takeIf { it.isNotBlank() }
      if (explicit != null) {
        return explicit
      }
      val osDir = if (org.gradle.internal.os.OperatingSystem.current().isMacOsX) {
        "MacOSX"
      } else {
        "Linux"
      }
      val conda = file("${project.rootDir}/.gradle/python/$osDir/Miniforge3/envs/python-$version/bin/python")
      return if (conda.exists()) conda.absolutePath else "python$version"
    }

    doLast {
      if (!serverHome.resolve("bin/gravitino.sh").isFile ||
          !serverHome.resolve("libs").isDirectory) {
        throw GradleException(
          "Gravitino server distribution is incomplete; protect existing distribution data " +
            "before rebuilding with ./gradlew compileDistribution -PskipWeb=true -x test"
        )
      }
      val artifacts = projectDir.resolve("dist").listFiles { file ->
        file.name.startsWith("apache-gravitino-") || file.name.startsWith("apache_gravitino-")
      }?.filter { it.name.endsWith(".tar.gz") } ?: emptyList()
      if (artifacts.size != 1) {
        throw GradleException("Expected one Python client source distribution")
      }
      val args = mutableListOf(
        interpreter("3.12", "coreCompatibilityPython"),
        projectDir.resolve("scripts/run_core_compatibility_matrix.py").absolutePath,
        "--artifact", artifacts.single().absolutePath,
        "--python", interpreter("3.12", "coreCompatibilityPython"),
        "--minimum-python", interpreter("3.10", "coreCompatibilityMinimumPython"),
        "--gravitino-uri", "http://localhost:8090",
        "--gravitino-home", serverHome.absolutePath,
      )
      (project.findProperty("coreCompatibilityCases") as? String)?.let {
        args += listOf("--cases", it)
      }
      val process = ProcessBuilder(args).inheritIO().start()
      if (process.waitFor() != 0) {
        throw GradleException("Core SDK compatibility matrix failed")
      }
    }
  }

  // Deploy to https://pypi.org/project/gravitino/
  register("deploy", VenvTask::class) {
    dependsOn(distribution)
    val twine_password = System.getenv("TWINE_PASSWORD")
    venvExec = "twine"
    args = listOf("upload", "dist/*", "-p${twine_password}")
  }

  register("clean", Delete::class) {
    delete("build")
    delete("dist")
    delete("docs/build")
    delete("docs/source/generated")
    delete("gravitino/version.ini")
    delete("apache_gravitino.egg-info")
    delete("tests/unittests/htmlcov")
    delete("tests/unittests/.coverage")
    delete("tests/integration/htmlcov")
    delete("tests/integration/.coverage")

    doLast {
      deleteCacheDir(".pytest_cache")
      deleteCacheDir("__pycache__")
    }
  }

  matching {
    it.name.endsWith("envSetup")
  }.all {
    // add install package and code formatting before any tasks
    finalizedBy(pipInstall, black, pylint, build)
  }
}
