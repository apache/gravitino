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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.time.Instant;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Names the local keytab files that Kerberos logins read, and keeps them in a directory of their
 * own.
 *
 * <p>The JDK keeps the keys of every keytab path it reads until the JVM exits, and returns them
 * while the file at the path keeps its modification time or is not a valid keytab. So a name is
 * reused only for the same keytab URI and content, and for a link to a local file the same
 * modification time, once its previous user deletes the file and releases the slot. The server
 * loads this class once for all catalog class loaders, so names are also reused after a catalog is
 * reloaded.
 *
 * <p>The first call to {@link #directory()} of each copy of this class locks its directory while
 * the copy is loaded. A JVM that exits without deleting its files leaves the lock free, and a later
 * JVM on a host with the same name and working directory deletes them, as it deletes the empty
 * directory and lock file that a JVM leaves when it exits normally. Files stay when the host name
 * changes or cannot be resolved, when the JVM exits before it locks its directory, when the
 * directory cannot be locked, when this user cannot enter it or open its lock file, as for another
 * user's, and when another user could replace {@code keytabs} or a directory in it with a link:
 * when {@code keytabs} is a link or belongs to another user, when its group or others may write to
 * it, or when a directory above it belongs to another user than this one and the superuser, or lets
 * others rename its entries. {@link #directory()} creates {@code keytabs}, if it does not exist,
 * and this copy's directory under it for their owner only. Where the file system has no POSIX
 * permissions, as on Windows, only the owner of {@code keytabs}, each directory, and its lock file
 * is checked.
 *
 * <p>Earlier versions wrote their keytab files into {@code keytabs} itself and did not lock them,
 * so nothing tells whether the JVM that wrote one still uses it. They are not deleted.
 */
public final class KeytabNames {

  private static final Logger LOG = LoggerFactory.getLogger(KeytabNames.class);

  private static final String ROOT = "keytabs";
  private static final Pattern DIRECTORY = Pattern.compile("gravitino-([0-9a-f]{16})-[0-9a-f]{16}");
  private static final String LOCK_PREFIX = ".lock-";
  private static final int STICKY = 01000;
  private static final Path PROC_SELF = Paths.get("/proc/self");
  private static final FileAttribute<Set<PosixFilePermission>> OWNER_ONLY =
      PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"));
  private static final long RETRY_NANOS = TimeUnit.MINUTES.toNanos(1);
  // Tells apart the JVMs that share a working directory. The copies of this class in one JVM share
  // it through a system property, so that none opens the lock file of another, unless the property
  // holds something else: closing a channel on a file releases every lock the JVM holds on it.
  private static final String JVM = systemJvmId();
  // Tells apart the copies of this class in a JVM.
  private static final String TOKEN = randomId();
  // A failed login reports the keytab path, so a name holds a keyed hash of the keytab URI and
  // content, which tells nothing about the file, nor whether two URIs hold the same bytes.
  private static final HashFunction HASH =
      Hashing.hmacSha256(UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
  // The used slots of each prefix, guarded by the map.
  private static final Map<String, BitSet> SLOTS = new HashMap<>();
  // The channels of this copy's lock file and of the lock files that other copies in this JVM
  // hold, by path. They stay open: closing a channel releases the locks the JVM holds on its file.
  // Guarded by the map, as are the fields below.
  private static final Map<Path, FileChannel> CHANNELS = new HashMap<>();
  private static boolean locked;
  private static boolean swept;
  private static boolean claiming;
  private static boolean warned;
  private static boolean tried;
  private static long lastClaimNanos;

  private KeytabNames() {}

  /**
   * Returns the directory of the keytab files of this copy of the class, which it locks and, once
   * locked, deletes the directories of the JVMs on this host that exited without deleting theirs.
   * That runs on a daemon thread, which the caller does not wait for. After a failure, it is tried
   * again by the first call a minute later. Each attempt first creates {@code keytabs}, if it does
   * not exist, and this copy's directory under it for their owner only.
   *
   * @return the directory, which may not exist yet
   */
  public static File directory() {
    File dir = new File(ROOT, "gravitino-" + JVM + "-" + TOKEN);
    synchronized (CHANNELS) {
      if ((locked && swept)
          || claiming
          || (tried && System.nanoTime() - lastClaimNanos < RETRY_NANOS)) {
        return dir;
      }
      claiming = true;
      tried = true;
      lastClaimNanos = System.nanoTime();
      // Before any caller fetches a keytab into the directory, which would create keytabs and the
      // per-JVM directory with the default permissions.
      createRoot(dir.getParentFile());
      createRoot(dir);
    }
    try {
      Thread thread = new Thread(() -> claim(dir), "gravitino-keytab-directory");
      thread.setDaemon(true);
      // When the server releases a catalog class loader, it stops the threads that run with it;
      // this one runs with the loader of this class.
      thread.setContextClassLoader(KeytabNames.class.getClassLoader());
      thread.start();
    } catch (Throwable t) {
      boolean first;
      synchronized (CHANNELS) {
        claiming = false;
        first = !warned;
        warned = true;
      }
      // The keytab files are written there all the same.
      if (first) {
        LOG.warn("Failed to start locking the keytab directory {}", dir, t);
      } else {
        LOG.debug("Failed to start locking the keytab directory {}", dir, t);
      }
    }
    return dir;
  }

  /**
   * Returns the prefix of the names of a keytab file with the given content.
   *
   * @param identifier the identifier of the entity that the keytab file is for
   * @param keytabUri the URI the keytab is fetched from
   * @param content the content of the fetched keytab
   * @param modified the modification time of the local file that the keytab file links to, read
   *     before the content, or null for a copy
   * @return the prefix, which holds the identifier and a keyed hash of the URI, the content and the
   *     modification time
   */
  public static String prefix(
      String identifier, String keytabUri, byte[] content, @Nullable FileTime modified) {
    byte[] uri = keytabUri.getBytes(StandardCharsets.UTF_8);
    Hasher hasher = HASH.newHasher().putInt(uri.length).putBytes(uri);
    if (modified == null) {
      hasher.putBoolean(false);
    } else {
      Instant time = modified.toInstant();
      hasher.putBoolean(true).putLong(time.getEpochSecond()).putInt(time.getNano());
    }
    return identifier + "-" + hasher.putBytes(content).hash();
  }

  /**
   * Reserves the lowest slot of the prefix that no keytab file holds.
   *
   * @param prefix the prefix of the names
   * @return the slot, which the name ends with
   */
  public static int reserve(String prefix) {
    synchronized (SLOTS) {
      BitSet used = SLOTS.computeIfAbsent(prefix, p -> new BitSet());
      int slot = used.nextClearBit(0);
      used.set(slot);
      return slot;
    }
  }

  /**
   * Frees a slot once the keytab file that held it is deleted.
   *
   * @param prefix the prefix of the names
   * @param slot the slot that {@link #reserve(String)} returned
   */
  public static void release(String prefix, int slot) {
    synchronized (SLOTS) {
      BitSet used = SLOTS.get(prefix);
      if (used == null) {
        return;
      }
      used.clear(slot);
      if (used.isEmpty()) {
        SLOTS.remove(prefix);
      }
    }
  }

  @VisibleForTesting
  static boolean isClaiming() {
    synchronized (CHANNELS) {
      return claiming;
    }
  }

  @VisibleForTesting
  static boolean isSwept() {
    synchronized (CHANNELS) {
      return swept;
    }
  }

  @VisibleForTesting
  static void retryNow() {
    synchronized (CHANNELS) {
      lastClaimNanos = System.nanoTime() - RETRY_NANOS;
    }
  }

  @VisibleForTesting
  static boolean hasReservedSlots(String prefix) {
    synchronized (SLOTS) {
      return SLOTS.containsKey(prefix);
    }
  }

  /**
   * Locks the directory. Its lock file is locked under another name first, so that a lock file that
   * exists is always locked while the copy of this class that made it is loaded.
   *
   * @param dir the directory
   * @param host the host name, which the lock file is named after
   * @return the channel that holds the lock, which must stay open
   * @throws IOException if the directory cannot be locked
   */
  @VisibleForTesting
  static FileChannel lock(File dir, String host) throws IOException {
    Path dirPath = dir.toPath();
    if (dirPath.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      Files.createDirectories(dirPath, OWNER_ONLY);
    } else {
      Files.createDirectories(dirPath);
    }
    Path temp = Files.createTempFile(dirPath, ".lock", ".tmp");
    FileChannel channel = null;
    try {
      channel = FileChannel.open(temp, StandardOpenOption.READ, StandardOpenOption.WRITE);
      if (channel.tryLock() == null) {
        throw new IOException("Failed to lock " + temp);
      }
      Files.move(temp, dir.toPath().resolve(LOCK_PREFIX + host), StandardCopyOption.ATOMIC_MOVE);
      return channel;
    } catch (IOException | RuntimeException e) {
      if (channel != null) {
        closeQuietly(channel, e);
      }
      try {
        Files.deleteIfExists(temp);
      } catch (IOException | RuntimeException suppressed) {
        e.addSuppressed(suppressed);
      }
      throw e;
    }
  }

  /**
   * Deletes the keytab directories under the root that other JVMs on this host left behind: those
   * whose lock file for this host is not locked. Links are deleted, not their targets. Nothing is
   * deleted unless only this user, and the superuser above it, can change the root and the
   * directories above it, as another user could replace a directory with a link while it is
   * deleted.
   *
   * @param root the directory that holds the keytab directories
   * @param user the user this JVM runs as, who must own the root
   * @param jvm the id of this JVM, whose directories are never opened
   * @param host the host name of this JVM
   * @param held the channels on the lock files that this JVM holds, by path, which are not opened
   *     again; receives those found, which must stay open
   * @return the number of directories of exited JVMs whose keytab files it deleted
   * @throws IOException if the root, the attributes of an entry, or the files of a directory, could
   *     not be read, locked or deleted, which a later call may; the others are deleted all the same
   */
  @VisibleForTesting
  static int sweep(
      File root, UserPrincipal user, String jvm, String host, Map<Path, FileChannel> held)
      throws IOException {
    Path path;
    try {
      // Through no link, so that the directories checked are the ones the paths below go through.
      path = resolved(root.toPath());
      if (!isSecure(path, user)) {
        LOG.warn(
            "Not cleaning up the keytab files under {}: it is a link or not a directory, or a user"
                + " other than {} could change it or a directory above it. Run `chmod 700` on {}"
                + " (or `chmod go-w` on writable directories above it).",
            root,
            user.getName(),
            root);
        return 0;
      }
    } catch (NoSuchFileException e) {
      return 0;
    }
    int directories = 0;
    IOException failure = null;
    try (DirectoryStream<Path> dirs = Files.newDirectoryStream(path)) {
      for (Path dir : dirs) {
        Matcher name = DIRECTORY.matcher(dir.getFileName().toString());
        Path lock = dir.resolve(LOCK_PREFIX + host);
        if (!name.matches() || name.group(1).equals(jvm) || held.containsKey(lock)) {
          continue;
        }
        try {
          if (Files.readAttributes(dir, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS)
                  .isDirectory()
              && Files.getOwner(dir, LinkOption.NOFOLLOW_LINKS).equals(user)
              && isLockFile(lock, user)
              && deleteIfUnlocked(dir, lock, held)) {
            directories++;
          }
        } catch (NoSuchFileException e) {
          // Without a lock file for this host, or deleted by another JVM.
          LOG.debug("Skipped {} under the keytab directory", dir, e);
        } catch (IOException | RuntimeException e) {
          LOG.debug("Failed to delete {} under the keytab directory", dir, e);
          IOException cause = e instanceof IOException ? (IOException) e : new IOException(e);
          if (failure == null) {
            failure = cause;
          } else {
            failure.addSuppressed(cause);
          }
        }
      }
    } finally {
      if (directories > 0) {
        LOG.info(
            "Deleted the keytab files in {} directories of exited JVMs under {}",
            directories,
            root);
      }
    }
    if (failure != null) {
      throw failure;
    }
    return directories;
  }

  /**
   * Creates the root for its owner only, if it does not exist.
   *
   * @param root the directory that holds the keytab directories
   */
  @VisibleForTesting
  static void createRoot(File root) {
    Path path = root.toPath();
    try {
      if (path.getFileSystem().supportedFileAttributeViews().contains("posix")) {
        Files.createDirectory(path, OWNER_ONLY);
      } else {
        Files.createDirectory(path);
      }
    } catch (FileAlreadyExistsException e) {
      // Kept as it is: the cleanup checks its owner and permissions.
    } catch (IOException | RuntimeException e) {
      LOG.debug("Failed to create the keytab directory {}", root, e);
    }
  }

  /**
   * Returns whether only this user, and the superuser above it, can change the root and the
   * directories above it, so that none of them can be replaced with a link.
   *
   * @param root the directory that holds the keytab directories, with the links above it resolved
   * @param user the user this JVM runs as
   * @return whether the root is a directory of the user that its group and others may not write to,
   *     and each directory above it belongs to the user or the superuser and lets nobody else
   *     rename its entries; where the file system has no POSIX permissions, whether the user owns
   *     the root
   * @throws IOException if the attributes cannot be read
   */
  @VisibleForTesting
  static boolean isSecure(Path root, UserPrincipal user) throws IOException {
    if (!Files.readAttributes(root, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS)
            .isDirectory()
        || !Files.getOwner(root, LinkOption.NOFOLLOW_LINKS).equals(user)) {
      return false;
    }
    if (!root.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      return true;
    }
    Set<PosixFilePermission> permissions =
        Files.getPosixFilePermissions(root, LinkOption.NOFOLLOW_LINKS);
    if (permissions.contains(PosixFilePermission.GROUP_WRITE)
        || permissions.contains(PosixFilePermission.OTHERS_WRITE)) {
      return false;
    }
    for (Path dir = root.getParent(); dir != null; dir = dir.getParent()) {
      if (!isTrusted(dir, user)) {
        return false;
      }
    }
    return true;
  }

  @VisibleForTesting
  static String host() throws IOException {
    return InetAddress.getLocalHost().getHostName().replaceAll("[^A-Za-z0-9._-]", "_");
  }

  /**
   * Returns the id that the copies of this class in a JVM share through its system properties.
   *
   * @param properties the system properties
   * @return the id that the first copy put there, or a new one if the value there is not 16
   *     lowercase hex digits
   */
  @VisibleForTesting
  static String jvmId(Properties properties) {
    String id = randomId();
    Object shared = properties.putIfAbsent(KeytabNames.class.getName() + ".jvm", id);
    // A value that is not 16 lowercase hex digits is not used, so that the directory name matches
    // DIRECTORY. The copies then do not share an id.
    return shared instanceof String && ((String) shared).matches("[0-9a-f]{16}")
        ? (String) shared
        : id;
  }

  @VisibleForTesting
  static boolean isLockFile(Path lock, UserPrincipal user) throws IOException {
    try {
      return Files.readAttributes(lock, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS)
              .isRegularFile()
          && Files.getOwner(lock, LinkOption.NOFOLLOW_LINKS).equals(user);
    } catch (AccessDeniedException e) {
      // This user cannot enter the directory, such as a 0700 one of another user.
      LOG.debug("Skipped the keytab directory of {}", lock, e);
      return false;
    }
  }

  /**
   * Returns the effective OS user this JVM runs as, reading {@code /proc/self} on Linux so that
   * container UIDs missing from {@code /etc/passwd} and overridden {@code -Duser.name} properties
   * are handled accurately, and falling back to {@code user.name} elsewhere.
   *
   * @return the effective user principal
   * @throws IOException if the user cannot be resolved
   */
  @VisibleForTesting
  static UserPrincipal currentUser() throws IOException {
    return currentUser(PROC_SELF);
  }

  @VisibleForTesting
  static UserPrincipal currentUser(Path procSelf) throws IOException {
    return currentUser(procSelf, System.getProperty("user.name"));
  }

  @VisibleForTesting
  static UserPrincipal currentUser(Path procSelf, String fallbackUserName) throws IOException {
    try {
      // Follow /proc/self to /proc/<pid>, whose owner is this process's effective UID.
      return Files.getOwner(procSelf);
    } catch (IOException | RuntimeException e) {
      LOG.debug("Falling back to user.name after reading {}", procSelf, e);
    }
    return FileSystems.getDefault()
        .getUserPrincipalLookupService()
        .lookupPrincipalByName(fallbackUserName);
  }

  private static void claim(File dir) {
    try {
      // Resolving the host name may take a while, so it runs here.
      String host = host();
      if (!isLocked()) {
        // Resolve before lock() and outside CHANNELS so a failure cannot leak an open channel.
        Path lockPath =
            resolved(dir.getParentFile().toPath())
                .resolve(dir.getName())
                .resolve(LOCK_PREFIX + host);
        FileChannel channel = lock(dir, host);
        synchronized (CHANNELS) {
          // Keyed by the path that the sweep finds it under.
          CHANNELS.put(lockPath, channel);
          locked = true;
        }
        // The lock file stays after the JVM exits, so that the next JVM on this host deletes a
        // keytab file that failed to be deleted at exit, and then the directory.
      }
      Map<Path, FileChannel> held;
      synchronized (CHANNELS) {
        held = new HashMap<>(CHANNELS);
      }
      try {
        // Not marked swept if it fails, so that a later call sweeps again.
        sweep(dir.getAbsoluteFile().getParentFile(), currentUser(), JVM, host, held);
      } finally {
        synchronized (CHANNELS) {
          CHANNELS.putAll(held);
        }
      }
      synchronized (CHANNELS) {
        swept = true;
      }
    } catch (IOException | RuntimeException e) {
      boolean first;
      synchronized (CHANNELS) {
        first = !warned;
        warned = true;
      }
      if (first) {
        LOG.warn("Failed to lock the keytab directory {} or to clean up the others", dir, e);
      } else {
        LOG.debug("Failed to lock the keytab directory {} or to clean up the others", dir, e);
      }
    } finally {
      synchronized (CHANNELS) {
        claiming = false;
      }
    }
  }

  // The absolute path with the links above it resolved, and the path itself kept, link or not.
  private static Path resolved(Path path) throws IOException {
    Path absolute = path.toAbsolutePath();
    Path parent = absolute.getParent();
    return parent == null ? absolute : parent.toRealPath().resolve(absolute.getFileName());
  }

  // Whether the user who owns a directory, or one of its group or others, could replace an entry
  // in it with a link: any of them who may write to it, but in a sticky directory only the owner
  // of the entry or of the directory. A path whose links above it are resolved.
  @VisibleForTesting
  static boolean isTrusted(Path dir, UserPrincipal user) throws IOException {
    if (!Files.getOwner(dir, LinkOption.NOFOLLOW_LINKS).equals(user)
        && unixAttribute(dir, "uid") != 0) {
      return false;
    }
    Set<PosixFilePermission> permissions =
        Files.getPosixFilePermissions(dir, LinkOption.NOFOLLOW_LINKS);
    if (!permissions.contains(PosixFilePermission.GROUP_WRITE)
        && !permissions.contains(PosixFilePermission.OTHERS_WRITE)) {
      return true;
    }
    int mode = unixAttribute(dir, "mode");
    return mode != -1 && (mode & STICKY) != 0;
  }

  // An attribute of the unix view, or -1 where the file system has none.
  @VisibleForTesting
  static int unixAttribute(Path path, String name) throws IOException {
    if (!path.getFileSystem().supportedFileAttributeViews().contains("unix")) {
      return -1;
    }
    return (Integer) Files.getAttribute(path, "unix:" + name, LinkOption.NOFOLLOW_LINKS);
  }

  private static String systemJvmId() {
    try {
      return jvmId(System.getProperties());
    } catch (SecurityException e) {
      // The copies then do not share an id.
      return randomId();
    }
  }

  private static String randomId() {
    return UUID.randomUUID().toString().replace("-", "").substring(0, 16);
  }

  private static void closeQuietly(FileChannel channel, Exception failure) {
    try {
      channel.close();
    } catch (IOException | RuntimeException suppressed) {
      failure.addSuppressed(suppressed);
    }
  }

  private static boolean isLocked() {
    synchronized (CHANNELS) {
      return locked;
    }
  }

  // Returns whether the lock was free and the directory held keytab files, which were deleted. A
  // JVM that exited normally leaves only the lock file.
  private static boolean deleteIfUnlocked(Path dir, Path lock, Map<Path, FileChannel> held)
      throws IOException {
    FileChannel channel;
    try {
      channel =
          FileChannel.open(
              lock, StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
    } catch (AccessDeniedException e) {
      // This user cannot open the lock file, such as one of another user.
      LOG.debug("Skipped the keytab directory {}", dir, e);
      return false;
    }
    FileLock acquired;
    try {
      acquired = channel.tryLock();
    } catch (OverlappingFileLockException e) {
      // Another copy of this class in this JVM holds it: one that is deleting the same directory,
      // or one whose id the system property did not give.
      held.put(lock, channel);
      return false;
    } catch (IOException | RuntimeException e) {
      closeQuietly(channel, e);
      throw e;
    }
    boolean deletedFiles = false;
    try {
      if (acquired == null) {
        // Another process holds it.
        return false;
      }
      try (DirectoryStream<Path> files = Files.newDirectoryStream(dir)) {
        for (Path file : files) {
          if (!file.equals(lock) && !Files.isDirectory(file, LinkOption.NOFOLLOW_LINKS)) {
            deletedFiles |= Files.deleteIfExists(file);
          }
        }
      }
    } finally {
      channel.close();
    }
    // Deleted after the channel is closed: NFS renames a file open on this host instead. No JVM
    // claims this directory again, as it is named after a JVM that has exited.
    Files.deleteIfExists(lock);
    try {
      Files.deleteIfExists(dir);
    } catch (IOException e) {
      // Without a lock file, it is not deleted again.
      LOG.debug("Kept the keytab directory {}", dir, e);
    }
    return deletedFiles;
  }
}
