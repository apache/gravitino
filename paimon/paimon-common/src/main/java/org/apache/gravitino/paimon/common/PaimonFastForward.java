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
package org.apache.gravitino.paimon.common;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.tag.Tag;
import org.apache.paimon.utils.BranchManager;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

/**
 * Protects the three metadata directories replaced by Paimon's filesystem fast-forward. The
 * recovery marker is published last when preparing and removed first when committing. Until then
 * the backup is immutable, so even an interrupted restore can be repeated.
 */
final class PaimonFastForward {
  private static final List<String> DIRECTORIES = List.of("schema", "snapshot", "tag");

  private final FileIO io;
  private final Path table;
  private final Path backup;
  private final Path marker;

  PaimonFastForward(FileIO io, Path table) {
    this.io = io;
    this.table = table;
    this.backup = new Path(table, ".rest-forward");
    this.marker = new Path(backup, "target");
  }

  void run(String branch, String sourceBranch, long firstSnapshot, Runnable forward)
      throws IOException {
    recover();
    // An interruption before publishing the marker can only leave an unused backup.
    if (io.exists(backup) && !io.delete(backup, true)) {
      throw new IOException("Cannot clear incomplete fast-forward backup at " + backup);
    }
    Path target = targetPath(branch);
    Path source = targetPath(sourceBranch);
    for (String name : DIRECTORIES) {
      copyDirectory(new Path(target, name), new Path(backup, name), false);
    }
    if (!io.tryToWriteAtomic(marker, branch)) {
      throw new IOException("Cannot publish fast-forward recovery marker at " + marker);
    }
    try {
      forward.run();
      // Paimon deletes superseded files with deleteFilesQuietly. A successful return can
      // still leave a later snapshot or a tag from the old history on the target.
      verifyDirectory(source, target, "snapshot", SnapshotManager.SNAPSHOT_PREFIX, firstSnapshot);
      verifyDirectory(
          source, target, "schema", FileSystemSchemaManager.SCHEMA_PREFIX, firstSnapshot);
      verifyDirectory(source, target, "tag", TagManager.TAG_PREFIX, firstSnapshot);
      finish();
    } catch (RuntimeException | IOException failure) {
      try {
        recover();
      } catch (RuntimeException | IOException recoveryFailure) {
        failure.addSuppressed(recoveryFailure);
      }
      throw failure;
    }
  }

  boolean pending() throws IOException {
    return io.exists(marker);
  }

  void recover() throws IOException {
    if (!pending()) {
      return;
    }
    Path target = targetPath(io.readFileUtf8(marker));
    for (String name : DIRECTORIES) {
      copyDirectory(new Path(backup, name), new Path(target, name), true);
    }
    finish();
  }

  private void verifyDirectory(
      Path source, Path target, String directory, String prefix, long firstSnapshot)
      throws IOException {
    Map<String, Path> expected = new HashMap<>();
    // A branch created from a tag starts partway through the target's history. Keep older
    // snapshots and their tags unless the source replaces them under the same name.
    if (!directory.equals("schema")) {
      for (Path file : metadataFiles(new Path(backup, directory), prefix)) {
        long id =
            directory.equals("tag")
                ? Tag.fromPath(io, file).id()
                : Long.parseLong(file.getName().substring(prefix.length()));
        if (id < firstSnapshot) {
          expected.put(file.getName(), file);
        }
      }
    }
    for (Path file : metadataFiles(new Path(source, directory), prefix)) {
      expected.put(file.getName(), file);
    }
    if (directory.equals("snapshot") && !expected.containsKey(prefix + firstSnapshot)) {
      throw new IOException("Missing source snapshot " + firstSnapshot + " at " + source);
    }
    if (directory.equals("schema") && expected.isEmpty()) {
      throw new IOException("Missing source schema at " + source);
    }
    for (Path actual : metadataFiles(new Path(target, directory), prefix)) {
      Path wanted = expected.remove(actual.getName());
      if (wanted == null || !io.readFileUtf8(wanted).equals(io.readFileUtf8(actual))) {
        throw new IOException("Unexpected fast-forward metadata at " + actual);
      }
    }
    if (!expected.isEmpty()) {
      throw new IOException("Incomplete fast-forward of " + directory + " at " + target);
    }
  }

  private List<Path> metadataFiles(Path directory, String prefix) throws IOException {
    List<Path> files = new ArrayList<>();
    if (io.exists(directory)) {
      for (FileStatus status : io.listStatus(directory)) {
        if (!status.isDir() && status.getPath().getName().startsWith(prefix)) {
          files.add(status.getPath());
        }
      }
    }
    return files;
  }

  private Path targetPath(String branch) throws IOException {
    if (branch.isBlank() || branch.contains("/") || branch.contains("\\")) {
      throw new IOException("Invalid fast-forward target at " + marker);
    }
    return new Path(BranchManager.branchPath(table, branch));
  }

  private void copyDirectory(Path from, Path to, boolean restore) throws IOException {
    Set<String> saved = new HashSet<>();
    if (io.exists(from)) {
      for (FileStatus status : io.listStatus(from)) {
        if (!status.isDir()) {
          Path file = status.getPath();
          saved.add(file.getName());
          Path copy = new Path(to, file.getName());
          io.copyFile(file, copy, true);
          // Never publish a partial backup or discard the marker after an incomplete restore.
          if (!io.exists(copy) || !io.readFileUtf8(file).equals(io.readFileUtf8(copy))) {
            throw new IOException("Incomplete fast-forward metadata copy at " + copy);
          }
        }
      }
    }
    if (from.getName().equals("schema")
        && saved.stream()
            .noneMatch(name -> name.startsWith(FileSystemSchemaManager.SCHEMA_PREFIX))) {
      throw new IOException("Missing fast-forward schema metadata at " + from);
    }
    if (restore && io.exists(to)) {
      // Remove files introduced by a partial copy, including new schema versions and hints.
      for (FileStatus status : io.listStatus(to)) {
        Path file = status.getPath();
        if (!status.isDir() && !saved.contains(file.getName()) && !io.delete(file, false)) {
          throw new IOException("Cannot remove incomplete fast-forward metadata at " + file);
        }
      }
    }
  }

  private void finish() throws IOException {
    if (!io.delete(marker, false)) {
      throw new IOException("Cannot clear fast-forward recovery marker at " + marker);
    }
    io.deleteDirectoryQuietly(backup);
  }
}
