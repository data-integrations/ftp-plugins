/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.batch.source.ftp;

import org.apache.hadoop.fs.Path;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Creates Hadoop paths from the file names and paths that an FTP or SFTP server returns.
 */
final class FTPPathUtils {

  private static final String E_INVALID_FILE_NAME =
    "Invalid file name '%s' in directory '%s'. File names cannot contain '/', '\\', ':' or control characters.";
  private static final String E_INVALID_PATH = "Invalid path '%s' returned by the server.";

  private FTPPathUtils() {
  }

  /**
   * Returns the path of a file or directory in a directory listing.
   *
   * @param fileSystem URI of the file system that contains the directory
   * @param directory the listed directory
   * @param name name of the file or directory in the listing
   * @return path of the file or directory
   */
  static Path getEntryPath(URI fileSystem, Path directory, @Nullable String name) {
    String parent = normalizeParentPath(directory.toUri().getPath());
    if (!isFileName(name)) {
      throw new IllegalArgumentException(String.format(E_INVALID_FILE_NAME, sanitize(name), sanitize(parent)));
    }
    Path path = new Path(fileSystem.getScheme(), fileSystem.getAuthority(),
                         parent.endsWith(Path.SEPARATOR) ? parent + name : parent + Path.SEPARATOR + name);
    // the path has to be the given name in the given directory of the given file system
    if (!Objects.equals(fileSystem.getScheme(), path.toUri().getScheme())
      || !Objects.equals(fileSystem.getAuthority(), path.toUri().getAuthority())
      || !parent.equals(path.getParent().toUri().getPath())
      || !path.getName().equals(name)) {
      throw new IllegalArgumentException(String.format(E_INVALID_FILE_NAME, sanitize(name), sanitize(parent)));
    }
    return path;
  }

  /**
   * Returns the working directory that the server reported. It is only used to resolve relative paths.
   * Some servers don't report an absolute path, for example the name of a library. The root directory is used then.
   *
   * @param path working directory reported by the server
   * @return path of the working directory, without scheme and authority
   */
  static Path getWorkingDirectory(@Nullable String path) {
    String normalized = normalizeWindowsDrive(path);
    return isAbsolutePath(normalized) ? new Path(null, null, normalized) : new Path(Path.SEPARATOR);
  }

  /**
   * Returns the path that the server resolved a file or link to.
   *
   * @param path absolute path returned by the server
   * @return the path, without scheme and authority
   */
  static Path getRealPath(@Nullable String path) {
    String normalized = normalizeWindowsDrive(path);
    if (!isAbsolutePath(normalized)) {
      throw new IllegalArgumentException(String.format(E_INVALID_PATH, sanitize(path)));
    }
    return new Path(null, null, normalized);
  }

  private static String normalizeParentPath(@Nullable String parent) {
    if (parent == null || parent.isEmpty()) {
      return Path.SEPARATOR;
    }
    int end = parent.length();
    while (end > 1 && parent.charAt(end - 1) == '/') {
      end--;
    }
    return parent.substring(0, end);
  }

  @Nullable
  private static String normalizeWindowsDrive(@Nullable String path) {
    // some Windows SFTP servers omit the leading slash on drive paths such as "C:/Users/user"
    return hasWindowsDrivePrefix(path) ? Path.SEPARATOR + path : path;
  }

  static boolean isDotSegment(@Nullable String name) {
    return ".".equals(name) || "..".equals(name);
  }

  private static boolean isFileName(@Nullable String name) {
    return name != null && !name.isEmpty() && !isDotSegment(name)
      && name.indexOf('/') < 0 && name.indexOf(':') < 0 && !hasUnsupportedCharacter(name);
  }

  /**
   * A colon is fine here, because Windows servers return paths such as '/C:/Users/user'.
   */
  private static boolean isAbsolutePath(@Nullable String path) {
    if (path == null || !path.startsWith("/") || path.startsWith("//") || hasUnsupportedCharacter(path)) {
      return false;
    }
    List<String> segments = Arrays.asList(path.split("/"));
    return !segments.contains(".") && !segments.contains("..");
  }

  private static boolean hasWindowsDrivePrefix(@Nullable String path) {
    if (path == null || path.length() < 3 || path.charAt(1) != ':' || path.charAt(2) != '/') {
      return false;
    }
    char drive = path.charAt(0);
    return (drive >= 'A' && drive <= 'Z') || (drive >= 'a' && drive <= 'z');
  }

  private static boolean hasUnsupportedCharacter(String text) {
    return text.chars().anyMatch(c -> c == '\\' || c < ' ' || c == '\u007F');
  }

  @Nullable
  private static String sanitize(@Nullable String text) {
    return text == null ? null : text.replaceAll("\\p{Cntrl}", "?");
  }
}
