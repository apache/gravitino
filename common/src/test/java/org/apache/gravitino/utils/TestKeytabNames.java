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
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.nio.file.attribute.UserPrincipalNotFoundException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
    runInAnotherJvm(ClaimCheck.class, workingDir, String.valueOf(failing));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDirectoryCreatesTheRootForItsOwnerOnly(
      boolean existingRoot, @TempDir File workingDir) throws Exception {
    runInAnotherJvm(RootCheck.class, workingDir, String.valueOf(existingRoot));
  }

  @Test
  public void testSweepDeletesTheDirectoriesOfExitedJvmsOnThisHost(
      @TempDir File root, @TempDir File outside) throws Exception {
    assumeSecure(root);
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

    Map<Path, FileChannel> held = new HashMap<>();
    Assertions.assertEquals(1, KeytabNames.sweep(root, user(root), JVM, "host", held));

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
    Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", held));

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
  public void testSweepKeepsTheFilesOfEarlierVersions(@TempDir File root) throws Exception {
    String hash = KeytabNames.prefix("", "file:///a.keytab", new byte[] {1}, null).substring(1);
    String uuid = UUID.randomUUID().toString();
    // Written into the root without a lock by earlier versions, with the temporary files of their
    // fetches, and by other catalogs.
    String[] names = {
      "gravitino-gravitino.v1.uid1",
      "gravitino-",
      "gravitino-gravitino.v1.uid1.symlink.tmp",
      "gravitino-gravitino.v1.uid1.123456789.tmp",
      "gravitino-gravitino.v1.uid1-" + hash + "-0",
      "gravitino-gravitino.v1.uid1-fetch-" + uuid,
      "gravitino-gravitino.v1.uid1-keytab"
    };
    for (String name : names) {
      Files.write(new File(root, name).toPath(), new byte[] {1});
    }

    Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));

    for (String name : names) {
      Assertions.assertTrue(new File(root, name).exists(), name);
    }
  }

  @Test
  public void testSweepDeletesNothingUnderALinkedRoot(@TempDir File root, @TempDir File outside)
      throws Exception {
    File exited = directory(outside, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    File keytab = new File(exited, "gravitino-id-hash-0");
    Files.write(keytab.toPath(), new byte[] {1});
    File link = new File(root, "keytabs");
    Files.createSymbolicLink(link.toPath(), outside.toPath());

    Assertions.assertEquals(0, KeytabNames.sweep(link, user(link), JVM, "host", new HashMap<>()));

    Assertions.assertTrue(keytab.exists());
  }

  @Test
  public void testSweepSkipsARootThatIsAFile(@TempDir File root) throws Exception {
    File file = new File(root, "keytabs");
    Files.write(file.toPath(), new byte[] {1});

    // Not a failure: a later sweep would find the same file.
    Assertions.assertEquals(0, KeytabNames.sweep(file, user(file), JVM, "host", new HashMap<>()));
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
    Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", held));

    Assertions.assertTrue(keytab.exists());
    Assertions.assertTrue(target.exists());
    Assertions.assertTrue(held.isEmpty());
  }

  @Test
  public void testSweepKeepsTheDirectoryThatAnotherProcessLocked(@TempDir File root)
      throws Exception {
    assumeSecure(root);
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
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", held));
      Assertions.assertTrue(keytab.exists());
      Assertions.assertTrue(held.isEmpty());
    } finally {
      process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
    }
    Assertions.assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the lock holder did not exit");
    // Killing the process frees its lock, and the next sweep deletes what it left.
    Assertions.assertEquals(1, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
    Assertions.assertFalse(other.exists());
  }

  @Test
  public void testSweepKeepsTheDirectoryThatAnotherCopyInThisJvmLocked(@TempDir File root)
      throws Exception {
    assumeSecure(root);
    // As if a copy of this class did not see the id of this JVM.
    File other = directory(root, OTHER_JVM);
    FileChannel lock = KeytabNames.lock(other, "host");
    try {
      File keytab = new File(other, "gravitino-id-hash-0");
      Files.write(keytab.toPath(), new byte[] {1});

      Map<Path, FileChannel> held = new HashMap<>();
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", held));

      Assertions.assertTrue(keytab.exists());
      // Closing the channel would release the lock of the other copy.
      Assertions.assertEquals(1, held.size());
      FileChannel probe = held.values().iterator().next();
      Assertions.assertTrue(probe.isOpen());
      // A later sweep does not open the lock file again.
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", held));
      Assertions.assertEquals(1, held.size());
      Assertions.assertSame(probe, held.values().iterator().next());
      for (FileChannel channel : held.values()) {
        channel.close();
      }
    } finally {
      lock.close();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"rwxrwx---", "rwx---rwx", "rwxrwxrwx"})
  public void testSweepDeletesNothingUnderARootTheGroupOrOthersMayWrite(
      String permissions, @TempDir File root) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
    // Another member of the group could replace the directory with a link while it is deleted.
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString(permissions));

    Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));

    Assertions.assertTrue(exited.exists());
  }

  @Test
  public void testSweepDeletesNothingUnderARootOfAnotherUser(@TempDir File root) throws Exception {
    UserPrincipal nobody;
    try {
      nobody =
          root.toPath()
              .getFileSystem()
              .getUserPrincipalLookupService()
              .lookupPrincipalByName("nobody");
    } catch (UserPrincipalNotFoundException | UnsupportedOperationException e) {
      Assumptions.assumeTrue(false, "no user nobody: " + e);
      return;
    }
    Assumptions.assumeFalse(nobody.equals(user(root)), "the tests run as nobody");
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});

    // As if this JVM ran as nobody: the user who owns the root could replace a directory with a
    // link. Pin isSecure() directly as well, because sweep() also checks directory/lock ownership.
    Assertions.assertFalse(KeytabNames.isSecure(root.toPath().toRealPath(), nobody));
    Assertions.assertEquals(0, KeytabNames.sweep(root, nobody, JVM, "host", new HashMap<>()));

    Assertions.assertTrue(exited.exists());
  }

  @Test
  public void testRootIsCreatedForItsOwnerOnly(@TempDir File parent) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File root = new File(parent, "keytabs");
    KeytabNames.createRoot(root);
    Assertions.assertEquals("rwx------", posix(root));
    // One that exists is kept as it is.
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwxr-xr-x"));
    KeytabNames.createRoot(root);
    Assertions.assertEquals("rwxr-xr-x", posix(root));
  }

  @ParameterizedTest
  @CsvSource({"rwxrwx---,01770", "rwx---rwx,01707"})
  public void testSweepDeletesNothingUnderARootThatOthersCouldReplace(
      String permissions, String stickyOctal, @TempDir File base) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    assumeSecure(base);
    // Two levels above keytabs: the group or others may rename entries of an ancestor directory.
    File shared = new File(base, "shared");
    Files.createDirectory(shared.toPath());
    File work = new File(shared, "work");
    Files.createDirectory(work.toPath());
    // Swept whatever the umask is, once the ancestor above is sticky.
    Files.setPosixFilePermissions(work.toPath(), PosixFilePermissions.fromString("rwx------"));
    File root = new File(work, "keytabs");
    Files.createDirectory(root.toPath());
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwx------"));
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
    Files.setPosixFilePermissions(shared.toPath(), PosixFilePermissions.fromString(permissions));
    try {
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
      Assertions.assertTrue(exited.exists());
      // A sticky directory lets only the owner of an entry rename it.
      Assumptions.assumeTrue(
          FileSystems.getDefault().supportedFileAttributeViews().contains("unix"), "no unix view");
      Files.setAttribute(shared.toPath(), "unix:mode", Integer.decode(stickyOctal));
      Assertions.assertEquals(1, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
      Assertions.assertFalse(exited.exists());
    } finally {
      Files.setPosixFilePermissions(shared.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  public void testIsTrustedChecksAncestorOwnerAndStickyBit(@TempDir File dir) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("unix"), "no unix view");
    UserPrincipal owner = user(dir);
    Files.setPosixFilePermissions(dir.toPath(), PosixFilePermissions.fromString("rwx------"));
    Assertions.assertTrue(KeytabNames.isTrusted(dir.toPath(), owner));
    try {
      Files.setPosixFilePermissions(dir.toPath(), PosixFilePermissions.fromString("rwxrwx---"));
      Assertions.assertFalse(KeytabNames.isTrusted(dir.toPath(), owner));
      Files.setPosixFilePermissions(dir.toPath(), PosixFilePermissions.fromString("rwx---rwx"));
      Assertions.assertFalse(KeytabNames.isTrusted(dir.toPath(), owner));
      Files.setAttribute(dir.toPath(), "unix:mode", 01770);
      Assertions.assertTrue(KeytabNames.isTrusted(dir.toPath(), owner));
      Files.setAttribute(dir.toPath(), "unix:mode", 01707);
      Assertions.assertTrue(KeytabNames.isTrusted(dir.toPath(), owner));
    } finally {
      Files.setPosixFilePermissions(dir.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
    UserPrincipal nobody = lookupNobody(dir);
    if (nobody != null && !nobody.equals(owner)) {
      if (KeytabNames.unixAttribute(dir.toPath(), "uid") != 0) {
        Assertions.assertFalse(KeytabNames.isTrusted(dir.toPath(), nobody));
      }
      // Root-owned "/" is trusted even when checked for another user.
      Path fsRoot = dir.toPath().toAbsolutePath().getRoot();
      if (fsRoot != null && KeytabNames.unixAttribute(fsRoot, "uid") == 0) {
        Assertions.assertTrue(KeytabNames.isTrusted(fsRoot, nobody));
      }
    }
  }

  @Test
  public void testSweepResolvesSymlinkedAncestors(@TempDir File base) throws Exception {
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    assumeSecure(base);
    File target = new File(base, "target");
    Files.createDirectory(target.toPath());
    File root = new File(target, "keytabs");
    Files.createDirectory(root.toPath());
    Files.setPosixFilePermissions(root.toPath(), PosixFilePermissions.fromString("rwx------"));
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
    Path link = base.toPath().resolve("link");
    Files.createSymbolicLink(link, target.toPath());
    File linkedRoot = link.resolve("keytabs").toFile();
    Files.setPosixFilePermissions(target.toPath(), PosixFilePermissions.fromString("rwxrwx---"));
    try {
      // The real ancestor target is group-writable, so sweeping through the link must not delete.
      Assertions.assertEquals(
          0, KeytabNames.sweep(linkedRoot, user(root), JVM, "host", new HashMap<>()));
      Assertions.assertTrue(exited.exists());
      // Once the real ancestor is 0700, sweeping through the link must succeed (even on Linux
      // where the symlink itself has mode 0777).
      Files.setPosixFilePermissions(target.toPath(), PosixFilePermissions.fromString("rwx------"));
      Assertions.assertEquals(
          1, KeytabNames.sweep(linkedRoot, user(root), JVM, "host", new HashMap<>()));
      Assertions.assertFalse(exited.exists());
    } finally {
      Files.setPosixFilePermissions(target.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  public void testLockFileChecksOwner(@TempDir File root) throws Exception {
    UserPrincipal nobody = lookupNobody(root);
    Assumptions.assumeTrue(nobody != null && !nobody.equals(user(root)), "no distinct user nobody");
    Path lock = root.toPath().resolve(".lock-host");
    Files.write(lock, new byte[0]);
    Assertions.assertTrue(KeytabNames.isLockFile(lock, user(root)));
    Assertions.assertFalse(KeytabNames.isLockFile(lock, nobody));
  }

  @Test
  public void testCurrentUserFollowsProcSelfAndFallsBackToUserName(@TempDir File dir)
      throws Exception {
    Path target = dir.toPath().resolve("self-target");
    Files.createDirectory(target);
    Path link = dir.toPath().resolve("self");
    Files.createSymbolicLink(link, target);
    // An unresolvable fallback ensures procSelf is used rather than falling through to user.name.
    Assertions.assertEquals(Files.getOwner(target), KeytabNames.currentUser(link, "?"));
    // When "/" has a different owner than a symlink created by this user, verify getOwner follows
    // the symlink (as /proc/self is root-owned while /proc/<pid> is owned by the effective UID).
    Path fsRoot = dir.toPath().toAbsolutePath().getRoot();
    if (fsRoot != null && !Files.getOwner(fsRoot).equals(user(dir))) {
      Path linkToRoot = dir.toPath().resolve("self-to-root");
      Files.createSymbolicLink(linkToRoot, fsRoot);
      Assertions.assertEquals(Files.getOwner(fsRoot), KeytabNames.currentUser(linkToRoot, "?"));
    }
    Assertions.assertEquals(user(dir), KeytabNames.currentUser());
    UserPrincipal fallback =
        KeytabNames.currentUser(dir.toPath().resolve("missing"), System.getProperty("user.name"));
    Assertions.assertEquals(
        FileSystems.getDefault()
            .getUserPrincipalLookupService()
            .lookupPrincipalByName(System.getProperty("user.name")),
        fallback);
  }

  @Test
  public void testSweepFailsAndRetriesADirectoryItCouldNotDelete(@TempDir File root)
      throws Exception {
    assumeSecure(root);
    Assumptions.assumeTrue(
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"), "POSIX only");
    File exited = directory(root, OTHER_JVM);
    Files.write(new File(exited, ".lock-host").toPath(), new byte[0]);
    Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
    Files.setPosixFilePermissions(exited.toPath(), PosixFilePermissions.fromString("r-x------"));
    try {
      Assumptions.assumeFalse(Files.isWritable(exited.toPath()), "the user ignores permissions");
      Assertions.assertThrows(
          IOException.class,
          () -> KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
      // Nothing in the directory is deleted, the lock file included.
      Assertions.assertTrue(new File(exited, ".lock-host").exists());
    } finally {
      Files.setPosixFilePermissions(exited.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
    Assertions.assertEquals(1, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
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
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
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
      Assertions.assertEquals(0, KeytabNames.sweep(root, user(root), JVM, "host", new HashMap<>()));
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
    File dir = new File(root, "gravitino-" + OTHER_JVM + "-" + id());
    try (FileChannel lock = KeytabNames.lock(dir, "host")) {
      Assertions.assertArrayEquals(new String[] {".lock-host"}, dir.list());
      if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
        Assertions.assertEquals("rwx------", posix(dir));
      }
    }
  }

  private static UserPrincipal lookupNobody(File root) throws IOException {
    try {
      return root.toPath()
          .getFileSystem()
          .getUserPrincipalLookupService()
          .lookupPrincipalByName("nobody");
    } catch (UserPrincipalNotFoundException | UnsupportedOperationException e) {
      return null;
    }
  }

  private static File directory(File root, String jvm) throws IOException {
    Path dir = root.toPath().resolve("gravitino-" + jvm + "-" + id());
    return Files.createDirectory(dir).toFile();
  }

  private static String id() {
    return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
  }

  private static UserPrincipal user(File root) throws IOException {
    return Files.getOwner(root.toPath(), LinkOption.NOFOLLOW_LINKS);
  }

  // The cleanup runs under a temporary directory only if no other user could change the
  // directories above it.
  private static void assumeSecure(File dir) throws IOException {
    Assumptions.assumeTrue(
        KeytabNames.isSecure(dir.toPath().toRealPath(), user(dir)),
        "another user could change a directory above " + dir);
  }

  private static String posix(File file) throws IOException {
    return PosixFilePermissions.toString(Files.getPosixFilePermissions(file.toPath()));
  }

  // Runs the main method of the class in a JVM of its own, in the working directory, and fails or
  // skips the test as it exits.
  private static void runInAnotherJvm(Class<?> main, File workingDir, String... args)
      throws Exception {
    File log = new File(workingDir, main.getSimpleName() + ".log");
    List<String> command = new ArrayList<>();
    command.add(new File(System.getProperty("java.home"), "bin/java").getPath());
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(main.getName());
    command.addAll(Arrays.asList(args));
    Process process =
        new ProcessBuilder(command)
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

  /**
   * Leaves the directory of an exited JVM in the working directory, then checks that the first
   * {@link KeytabNames#directory()} locks its own directory and deletes the other one, or, when the
   * other one cannot be deleted, keeps it and deletes it on a later call. The file of an earlier
   * version stays.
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
      boolean posix = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
      if (posix) {
        // Swept whatever the umask is.
        Files.setPosixFilePermissions(
            exited.toPath().getParent(), PosixFilePermissions.fromString("rwx------"));
      }
      UserPrincipal user = KeytabNames.currentUser();
      check(
          user.equals(user(new File("keytabs"))),
          "currentUser " + user + " does not match owner of keytabs");
      if (!KeytabNames.isSecure(new File("keytabs").toPath().toRealPath(), user)) {
        System.out.println("Another user could change a directory above, which is then not swept");
        System.exit(SKIPPED);
      }
      Files.write(new File(exited, ".lock-" + host).toPath(), new byte[0]);
      Files.write(new File(exited, "gravitino-id-hash-0").toPath(), new byte[] {1});
      // Written by an earlier version.
      File earlier = new File("keytabs", "gravitino-gravitino.v1.uid1");
      Files.write(earlier.toPath(), new byte[] {1});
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
        check(earlier.exists(), "the file of an earlier version is deleted");
        // The lock stays held: as seen by another JVM id, the directory is locked by this JVM.
        Map<Path, FileChannel> held = new HashMap<>();
        KeytabNames.sweep(new File("keytabs"), user(new File("keytabs")), OTHER_JVM, host, held);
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
   * Checks that the first {@link KeytabNames#directory()} creates the root (when absent) and its
   * per-JVM directory for their owner only.
   */
  public static final class RootCheck {
    public static void main(String[] args) throws Exception {
      if (!FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
        System.out.println("POSIX only");
        System.exit(ClaimCheck.SKIPPED);
      }
      boolean existingRoot = Boolean.parseBoolean(args[0]);
      if (existingRoot) {
        Path root = new File("keytabs").toPath();
        Files.createDirectory(root);
        Files.setPosixFilePermissions(root, PosixFilePermissions.fromString("rwxr-xr-x"));
      }
      File dir = KeytabNames.directory();
      // Before the caller writes into the directory.
      String expectedRootPerms = existingRoot ? "rwxr-xr-x" : "rwx------";
      String rootPerms = posix(dir.getParentFile());
      if (!expectedRootPerms.equals(rootPerms)) {
        throw new AssertionError("keytabs is " + rootPerms + ", expected " + expectedRootPerms);
      }
      String dirPerms = posix(dir);
      if (!"rwx------".equals(dirPerms)) {
        throw new AssertionError(dir + " is " + dirPerms);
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
