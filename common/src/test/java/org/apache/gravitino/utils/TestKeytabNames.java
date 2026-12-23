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
package org.apache.gravitino.utils;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestKeytabNames {

  private static final String JVM = "0123456789abcdef";
  private static final String OTHER_JVM = "fedcba9876543210";

  @Test
  public void testPrefixDependsOnIdentifierUriContentAndModificationTime() {
    byte[] content = "keys".getBytes(StandardCharsets.UTF_8);
    FileTime modified = FileTime.fromMillis(1_000);
    String prefix = KeytabNames.prefix("id", "file:///a.keytab", content, null);
    Assertions.assertEquals(
        prefix, KeytabNames.prefix("id", "file:///a.keytab", content.clone(), null));
    Assertions.assertTrue(prefix.startsWith("id-"), prefix);
    Assertions.assertNotEquals(
        prefix, KeytabNames.prefix("other", "file:///a.keytab", content, null));
    Assertions.assertNotEquals(prefix, KeytabNames.prefix("id", "file:///b.keytab", content, null));
    Assertions.assertNotEquals(
        prefix,
        KeytabNames.prefix(
            "id", "file:///a.keytab", "other".getBytes(StandardCharsets.UTF_8), null));
    // The URI length is hashed too, so moving bytes between the URI and the content changes it.
    Assertions.assertNotEquals(
        KeytabNames.prefix("id", "ab", "c".getBytes(StandardCharsets.UTF_8), null),
        KeytabNames.prefix("id", "a", "bc".getBytes(StandardCharsets.UTF_8), null));
    // Moved across the byte that tells a copy from a link as well.
    Assertions.assertNotEquals(
        KeytabNames.prefix("id", "a\u0000", new byte[] {'c'}, null),
        KeytabNames.prefix("id", "a", new byte[] {0, 'c'}, null));
    // A link is named after the modification time of its target too.
    String linked = KeytabNames.prefix("id", "file:///a.keytab", content, modified);
    Assertions.assertNotEquals(prefix, linked);
    Assertions.assertEquals(
        linked, KeytabNames.prefix("id", "file:///a.keytab", content, FileTime.fromMillis(1_000)));
    Assertions.assertNotEquals(
        linked, KeytabNames.prefix("id", "file:///a.keytab", content, FileTime.fromMillis(1_001)));
  }

  @Test
  public void testReservesTheLowestFreeSlot() {
    String prefix = KeytabNames.prefix("slots", "file:///slots.keytab", new byte[] {1}, null);
    Assertions.assertEquals(0, KeytabNames.reserve(prefix));
    Assertions.assertEquals(1, KeytabNames.reserve(prefix));
    Assertions.assertEquals(2, KeytabNames.reserve(prefix));
    KeytabNames.release(prefix, 1);
    Assertions.assertEquals(1, KeytabNames.reserve(prefix));
    KeytabNames.release(prefix, 0);
    KeytabNames.release(prefix, 1);
    KeytabNames.release(prefix, 2);
    Assertions.assertFalse(KeytabNames.hasReservedSlots(prefix));
    Assertions.assertEquals(0, KeytabNames.reserve(prefix));
    KeytabNames.release(prefix, 0);
    // Releasing a slot of a prefix that holds none does nothing.
    KeytabNames.release(prefix, 5);
    Assertions.assertEquals(0, KeytabNames.reserve(prefix));
    KeytabNames.release(prefix, 0);
    Assertions.assertFalse(KeytabNames.hasReservedSlots(prefix));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDirectoryIsLockedAndOthersLeftOnThisHostAreDeleted(
      boolean failing, @TempDir File workingDir) throws Exception {
    // In a JVM of its own, so that the cleanup stays in its working directory.
    File log = new File(workingDir, "claim-check.log");
    Process process =
        new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/java").getPath(),
                "-cp",
                System.getProperty("java.class.path"),
                ClaimCheck.class.getName(),
                String.valueOf(failing))
            .directory(workingDir)
            .redirectErrorStream(true)
            .redirectOutput(log)
            .start();
    try {
      boolean finished = process.waitFor(60, TimeUnit.SECONDS);
      String output = new String(Files.readAllBytes(log.toPath()), StandardCharsets.UTF_8);
      Assertions.assertTrue(finished, "the check did not finish: " + output);
      Assumptions.assumeFalse(process.exitValue() == ClaimCheck.SKIPPED, output);
      Assertions.assertEquals(0, process.exitValue(), output);
    } finally {
      process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testSweepDeletesTheDirectoriesOfExitedJvmsOnThisHost(
      @TempDir File root, @TempDir File outside) throws Exception {
    File target = new File(outside, "source.keytab");
    Files.write(target.toPath(), new byte[] {1});
    // Left by a JVM that exited: its lock file is not locked.
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {2});
    Files.createSymbolicLink(new File(exited, "gravitino-id-hash-1").toPath(), target.toPath());
    Files.createSymbolicLink(new File(exited, "gravitino-id-hash-2").toPath(), outside.toPath());
    // Left by a JVM that exited normally, which deleted its keytab files: deleted, not counted.
    File empty = directory(root, OTHER_JVM);
    Files.write(new File(empty, ".lock-host").toPath(), new byte[0]);
    if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
      // The group, unlike others, may write to it.
      Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwxrwx---"));
    }

    Map<Path, FileChannel> held = new HashMap<>();
    Assertions.assertEquals(1, KeytabNames.sweep(root, JVM, "host", held));

    Assertions.assertFalse(exited.exists());
    Assertions.assertFalse(empty.exists());
    // A link is deleted, not the file or directory it links to.
    Assertions.assertTrue(target.exists());
    Assertions.assertTrue(held.isEmpty());
  }

  @Test
  public void testSweepKeepsWhatIsNotADirectoryOfAnExitedJvmOnThisHost(
      @TempDir File root, @TempDir File outside) throws Exception {
    // A directory of this JVM, which is never opened.
    File own = directory(root, JVM);
    Files.write(new File(own, ".lock-host").toPath(), new byte[0]);
    // A JVM on another host, whose locks this host may not see.
    File otherHost = directory(root, OTHER_JVM);
    Files.write(new File(otherHost, ".lock-other").toPath(), new byte[0]);
    // A JVM that has not renamed its lock file yet.
    File locking = directory(root, OTHER_JVM);
    Files.write(new File(locking, ".lock123.tmp").toPath(), new byte[0]);
    // A directory with another name.
    File otherName = new File(root, "gravitino-" + OTHER_JVM + "-" + id() + "-x");
    Files.createDirectory(otherName.toPath());
    Files.write(new File(otherName, ".lock-host").toPath(), new byte[0]);
    // A link to a directory of an exited JVM elsewhere.
    File linkedTarget = directory(outside, OTHER_JVM);
    Files.write(new File(linkedTarget, ".lock-host").toPath(), new byte[0]);
    File link = new File(root, "gravitino-" + OTHER_JVM + "-" + id());
    Files.createSymbolicLink(link.toPath(), linkedTarget.toPath());
    // The keytab files of other catalogs, and a file with the name of a directory.
    File hive = new File(root, "gravitino-" + id() + "-keytab");
    File plain = new File(root, "gravitino-" + OTHER_JVM + "-" + id());
    for (File file : new File[] {hive, plain}) {
      Files.write(file.toPath(), new byte[] {1});
    }

    Map<Path, FileChannel> held = new HashMap<>();
    Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", held));

    for (File file :
        new File[] {own, otherHost, locking, otherName, link, linkedTarget, hive, plain}) {
      Assertions.assertTrue(file.exists(), file.getName());
    }
    Assertions.assertTrue(new File(own, ".lock-host").exists());
    Assertions.assertTrue(new File(otherName, ".lock-host").exists());
    Assertions.assertTrue(new File(linkedTarget, ".lock-host").exists());
    Assertions.assertTrue(held.isEmpty());
  }

  @Test
  public void testSweepDeletesTheFilesOfEarlierVersions(@TempDir File root, @TempDir File outside)
      throws Exception {
    String hash = KeytabNames.prefix("", "file:///a.keytab", new byte[] {1}, null).substring(1);
    String uuid = UUID.randomUUID().toString();
    String[] earlier = {
      // From 1.2, for a fileset catalog and for a GVFS client, with the temporary files of the
      // fetch from 1.3 and 2.0.0.
      "gravitino-gravitino.v1.uid1",
      "gravitino-gravitino.v1.uid-1.symlink.tmp",
      "gravitino-",
      "gravitino-gravitino.v1.uid1.123456789.tmp",
      "gravitino-.123.tmp",
      // After 2.0.0, before this cleanup.
      "gravitino-gravitino.v1.uid1-" + hash + "-0",
      "gravitino--" + hash + "-12",
      "gravitino-gravitino.v1.uid1-" + uuid + "-1",
      "gravitino-gravitino.v1.uid1-fetch-" + uuid,
      "gravitino--fetch-" + uuid + ".symlink.tmp",
      "gravitino-gravitino.v1.uid1-fetch-" + uuid + ".123456789.tmp"
    };
    for (String name : earlier) {
      Files.write(new File(root, name).toPath(), new byte[] {1});
    }
    File target = new File(outside, "source.keytab");
    Files.write(target.toPath(), new byte[] {1});
    File link = new File(root, "gravitino-gravitino.v1.uid2-" + hash + "-0");
    Files.createSymbolicLink(link.toPath(), target.toPath());
    // Other catalogs, a directory with an earlier name, and names that only look like them.
    String[] kept = {
      "gravitino-gravitino.v1.uid1-keytab",
      "gravitino-lakehouse-iceberg-gravitino.v1.uid1-keytab",
      "gravitino-lakehouse-paimon-catalog-keytab",
      "gravitino-catalog",
      "gravitino-gravitino.v1.uid1-" + hash.substring(1) + "-0",
      "gravitino-gravitino.v1.uid1-fetch-" + uuid + ".tmp",
      "gravitino-gravitino.v1.uid1.tmp",
      "gravitino-gravitino.v1.uid1-keytab.123.tmp",
      "gravitino-gravitino.v1.uid1-keytab.symlink.tmp",
      ".gravitino-gravitino.v1.uid1.crc",
      // Named by 1.1 and earlier after a catalog id and entity name.
      "gravitino-1234567-metalake-catalog-schema",
      "other"
    };
    for (String name : kept) {
      Files.write(new File(root, name).toPath(), new byte[] {1});
    }
    File directory = new File(root, "gravitino-gravitino.v1.uid3");
    Files.createDirectory(directory.toPath());

    // Each file of an earlier version, and the link.
    Assertions.assertEquals(
        earlier.length + 1, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));

    for (String name : earlier) {
      Assertions.assertFalse(new File(root, name).exists(), name);
    }
    Assertions.assertFalse(Files.exists(link.toPath(), LinkOption.NOFOLLOW_LINKS));
    Assertions.assertTrue(target.exists());
    for (String name : kept) {
      Assertions.assertTrue(new File(root, name).exists(), name);
    }
    Assertions.assertTrue(directory.exists());
  }

  @Test
  public void testSweepSkipsAFileOfAnEarlierVersionItCannotDelete(@TempDir File root)
      throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File earlier = new File(root, "gravitino-gravitino.v1.uid1");
    Files.write(earlier.toPath(), new byte[] {1});
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    // Files directly under the root cannot be deleted, those in the directory can.
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("r-x------"));
    try {
      Assumptions.assumeFalse(Files.isWritable(root.toPath()), "the user ignores permissions");
      // Not a failure: a later sweep could not delete it either. The directory, which holds only
      // its lock file as after a normal exit, does not count.
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));
      Assertions.assertTrue(earlier.exists());
      Assertions.assertFalse(new File(exited, ".lock-host").exists());
    } finally {
      Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  public void testSweepDeletesNothingUnderALinkedRoot(@TempDir File root, @TempDir File outside)
      throws Exception {
    File exited = directory(outside, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    File earlier = new File(outside, "gravitino-gravitino.v1.uid1");
    Files.write(earlier.toPath(), new byte[] {1});
    File link = new File(root, "keytabs");
    Files.createSymbolicLink(link.toPath(), outside.toPath());

    Assertions.assertEquals(0, KeytabNames.sweep(link, JVM, "host", new HashMap<>()));

    Assertions.assertTrue(new File(exited, ".lock-host").exists());
    Assertions.assertTrue(earlier.exists());
  }

  @Test
  public void testSweepSkipsARootThatIsAFile(@TempDir File root) throws Exception {
    File file = new File(root, "keytabs");
    Files.write(file.toPath(), new byte[] {1});

    // Not a failure: a later sweep would find the same file.
    Assertions.assertEquals(0, KeytabNames.sweep(file, JVM, "host", new HashMap<>()));
  }

  @Test
  public void testSweepSkipsADirectoryWhoseLockFileIsALink(
      @TempDir File root, @TempDir File outside) throws Exception {
    File target = new File(outside, "lock");
    Files.write(target.toPath(), new byte[0]);
    File other = directory(root, OTHER_JVM);
    Files.createSymbolicLink(other.toPath().resolve(".lock-host"), target.toPath());
    File keytab = new File(other, "gravitino-id-hash-0");
    Files.write(keytab.toPath(), new byte[] {1});

    Map<Path, FileChannel> held = new HashMap<>();
    Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", held));

    Assertions.assertTrue(keytab.exists());
    Assertions.assertTrue(target.exists());
    Assertions.assertTrue(held.isEmpty());
  }

  @Test
  public void testSweepKeepsTheDirectoryThatAnotherProcessLocked(@TempDir File root)
      throws Exception {
    File other = directory(root, OTHER_JVM);
    File keytab = new File(other, "gravitino-id-hash-0");
    Files.write(keytab.toPath(), new byte[] {1});
    File locked = new File(root, "locked");
    File log = new File(root, "lock-holder.log");
    Process process =
        new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/java").getPath(),
                "-cp",
                System.getProperty("java.class.path"),
                LockHolder.class.getName(),
                other.getPath(),
                locked.getPath())
            .redirectErrorStream(true)
            .redirectOutput(log)
            .start();
    try {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
      while (!locked.exists()) {
        if (!process.isAlive()) {
          Assertions.fail(
              "the lock holder exited: "
                  + new String(Files.readAllBytes(log.toPath()), StandardCharsets.UTF_8));
        }
        Assertions.assertTrue(System.nanoTime() < deadline, "the lock holder did not lock");
        Thread.sleep(10);
      }
      Map<Path, FileChannel> held = new HashMap<>();
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", held));
      Assertions.assertTrue(keytab.exists());
      Assertions.assertTrue(held.isEmpty());
    } finally {
      process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
    }
    Assertions.assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the lock holder did not exit");
    // Killing the process frees its lock, and the next sweep deletes what it left.
    Assertions.assertEquals(1, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));
    Assertions.assertFalse(other.exists());
  }

  @Test
  public void testSweepKeepsTheDirectoryThatAnotherCopyInThisJvmLocked(@TempDir File root)
      throws Exception {
    // As if a copy of this class did not see the id of this JVM.
    File other = directory(root, OTHER_JVM);
    FileChannel lock = KeytabNames.lock(other, "host");
    try {
      File keytab = new File(other, "gravitino-id-hash-0");
      Files.write(keytab.toPath(), new byte[] {1});

      Map<Path, FileChannel> held = new HashMap<>();
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", held));

      Assertions.assertTrue(keytab.exists());
      // Closing the channel would release the lock of the other copy.
      Assertions.assertEquals(1, held.size());
      FileChannel probe = held.values().iterator().next();
      Assertions.assertTrue(probe.isOpen());
      // A later sweep does not open the lock file again.
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", held));
      Assertions.assertEquals(1, held.size());
      Assertions.assertSame(probe, held.values().iterator().next());
      for (FileChannel channel : held.values()) {
        channel.close();
      }
    } finally {
      lock.close();
    }
  }

  @Test
  public void testSweepDeletesNothingUnderARootOthersMayWrite(@TempDir File root) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwxrwxrwx"));

    Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));

    Assertions.assertTrue(exited.exists());
  }

  @Test
  public void testSweepFailsAndRetriesADirectoryItCouldNotDelete(@TempDir File root)
      throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
    Files.setPosixFilePermissions(exited.toPath(), PosixFilePermissions.fromString("r-x------"));
    try {
      Assumptions.assumeFalse(Files.isWritable(exited.toPath()), "the user ignores permissions");
      Assertions.assertThrows(
          IOException.class, () -> KeytabNames.sweep(root, JVM, "host", new HashMap<>()));
      // Nothing in the directory is deleted, the lock file included.
      Assertions.assertTrue(new File(exited, ".lock-host").exists());
    } finally {
      Files.setPosixFilePermissions(exited.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
    KeytabNames.sweep(root, JVM, "host", new HashMap<>());
    Assertions.assertFalse(exited.exists());
  }

  @Test
  public void testSweepSkipsTheDirectoryOfAnotherUser(@TempDir File root) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File other = directory(root, OTHER_JVM);
    Path lock = other.toPath().resolve(".lock-host");
    Files.write(lock, new byte[0]);
    // Only its owner can open a lock file, which is created 0600.
    Files.setPosixFilePermissions(lock, PosixFilePermissions.fromString("---------"));
    try {
      Assumptions.assumeFalse(Files.isWritable(lock), "the user ignores permissions");
      // Not a failure: a later sweep could not delete it either.
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));
      Assertions.assertTrue(other.exists());
    } finally {
      Files.setPosixFilePermissions(lock, PosixFilePermissions.fromString("rw-------"));
    }
  }

  @Test
  public void testSweepSkipsADirectoryItCannotEnter(@TempDir File root) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File other = directory(root, OTHER_JVM);
    Files.write(new File(other, ".lock-host").toPath(), new byte[0]);
    // As a 0700 directory of another user.
    Files.setPosixFilePermissions(other.toPath(), PosixFilePermissions.fromString("---------"));
    try {
      Assumptions.assumeFalse(Files.isReadable(other.toPath()), "the user ignores permissions");
      Assertions.assertEquals(0, KeytabNames.sweep(root, JVM, "host", new HashMap<>()));
      Assertions.assertTrue(other.exists());
    } finally {
      Files.setPosixFilePermissions(other.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  public void testCopiesShareTheJvmIdThroughTheProperties() {
    Properties properties = new Properties();
    String id = KeytabNames.jvmId(properties);
    Assertions.assertTrue(id.matches("[0-9a-f]{16}"), id);
    Assertions.assertEquals(id, KeytabNames.jvmId(properties));
    // A value that would not name a directory is not shared.
    for (String value : new String[] {"not-an-id", "0123456789abcde", "0123456789ABCDEF"}) {
      properties.put(KeytabNames.class.getName() + ".jvm", value);
      String own = KeytabNames.jvmId(properties);
      Assertions.assertTrue(own.matches("[0-9a-f]{16}"), own);
      Assertions.assertNotEquals(own, KeytabNames.jvmId(properties), value);
    }
  }

  @Test
  public void testLockFileIsNamedOnceLocked(@TempDir File root) throws Exception {
    File dir = directory(root, OTHER_JVM);
    try (FileChannel lock = KeytabNames.lock(dir, "host")) {
      Assertions.assertArrayEquals(new String[] {".lock-host"}, dir.list());
    }
  }

  private static File directory(File root, String jvm) throws IOException {
    Path dir = root.toPath().resolve("gravitino-" + jvm + "-" + id());
    return Files.createDirectory(dir).toFile();
  }

  private static String id() {
    return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
  }

  /**
   * Leaves the directory of an exited JVM in the working directory, then checks that the first
   * {@link KeytabNames#directory()} locks its own directory and deletes the other one, or, when the
   * other one cannot be deleted, keeps it and deletes it on a later call.
   */
  public static final class ClaimCheck {
    static final int SKIPPED = 2;

    public static void main(String[] args) throws Exception {
      boolean failing = Boolean.parseBoolean(args[0]);
      String host;
      try {
        host = KeytabNames.host();
      } catch (IOException e) {
        System.out.println("The host name does not resolve: " + e);
        System.exit(SKIPPED);
        return;
      }
      File exited = new File("keytabs", "gravitino-" + OTHER_JVM + "-" + id());
      Files.createDirectories(exited.toPath());
      Files.write(new File(exited, ".lock-" + host).toPath(), new byte[0]);
      Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
      // Written by an earlier version.
      File earlier = new File("keytabs", "gravitino-gravitino.v1.uid1");
      Files.write(earlier.toPath(), new byte[] {1});
      boolean posix = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
      if (posix
          && Files.getPosixFilePermissions(exited.toPath().getParent())
              .contains(PosixFilePermission.OTHERS_WRITE)) {
        System.out.println("Others may write to keytabs, which is then not swept");
        System.exit(SKIPPED);
      }
      if (failing) {
        if (!posix) {
          System.out.println("POSIX only");
          System.exit(SKIPPED);
        }
        Files.setPosixFilePermissions(
            exited.toPath(), PosixFilePermissions.fromString("r-x------"));
        if (Files.isWritable(exited.toPath())) {
          System.out.println("The user ignores permissions");
          System.exit(SKIPPED);
        }
      }

      File dir = KeytabNames.directory();
      try {
        check("keytabs".equals(dir.getParent()), "directory " + dir);
        check(dir.getName().matches("gravitino-[0-9a-f]{16}-[0-9a-f]{16}"), "directory " + dir);
        // Named after the id that the copies of the class share through the system properties.
        String jvm = System.getProperty(KeytabNames.class.getName() + ".jvm");
        check(
            dir.getName().startsWith("gravitino-" + jvm + "-"), "directory " + dir + ", id " + jvm);
        check(dir.equals(KeytabNames.directory()), "another directory on the second call");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        awaitClaimed(deadline);
        check(new File(dir, ".lock-" + host).exists(), "the directory is not locked");
        if (failing) {
          check(exited.exists() && !KeytabNames.isSwept(), "a failed sweep counts as done");
          check(
              dir.equals(KeytabNames.directory()) && !KeytabNames.isClaiming(),
              "a failed claim is tried again within a minute");
          Files.setPosixFilePermissions(
              exited.toPath(), PosixFilePermissions.fromString("rwx------"));
          // As if a minute had passed.
          KeytabNames.retryNow();
          check(dir.equals(KeytabNames.directory()), "another directory on a later call");
          awaitClaimed(deadline);
        }
        check(!exited.exists() && KeytabNames.isSwept(), "the other directory is not deleted");
        check(!earlier.exists(), "the file of an earlier version is not deleted");
        // The lock stays held: as seen by another JVM id, the directory is locked by this JVM.
        Map<Path, FileChannel> held = new HashMap<>();
        KeytabNames.sweep(new File("keytabs"), OTHER_JVM, host, held);
        check(dir.exists() && !held.isEmpty(), "the lock is not held");
      } finally {
        if (failing && exited.exists()) {
          Files.setPosixFilePermissions(
              exited.toPath(), PosixFilePermissions.fromString("rwx------"));
        }
      }
    }

    private static void awaitClaimed(long deadline) throws InterruptedException {
      while (KeytabNames.isClaiming()) {
        check(System.nanoTime() < deadline, "the directory was not claimed");
        Thread.sleep(10);
      }
    }

    private static void check(boolean condition, String message) {
      if (!condition) {
        throw new AssertionError(message);
      }
    }
  }

  /**
   * Locks a directory with {@link KeytabNames#lock(File, String)} until it is killed or the process
   * that started it exits, which closes its input.
   */
  public static final class LockHolder {
    public static void main(String[] args) throws Exception {
      try (FileChannel channel = KeytabNames.lock(new File(args[0]), "host")) {
        Files.createFile(new File(args[1]).toPath());
        while (System.in.read() != -1) {
          // Waits for the end of the input.
        }
      }
    }
  }
}
