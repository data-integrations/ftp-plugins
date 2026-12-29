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

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.Arrays;

/**
 * FTP file system of Hadoop, with the same checks for names and paths as in {@link SFTPFileSystem}.
 */
public class FTPFileSystem extends org.apache.hadoop.fs.ftp.FTPFileSystem {

  @Override
  public FSDataInputStream open(Path file, int bufferSize) throws IOException {
    checkPath(file);
    return super.open(makeQualified(file), bufferSize);
  }

  @Override
  public FileStatus getFileStatus(Path file) throws IOException {
    checkPath(file);
    FileStatus status = super.getFileStatus(makeQualified(file));
    checkPath(status.getPath());
    return status;
  }

  @Override
  public FileStatus[] listStatus(Path file) throws IOException {
    checkPath(file);
    Path directory = makeQualified(file);
    FileStatus target = getFileStatus(directory);
    if (target.isFile()) {
      return new FileStatus[]{target};
    }
    FileStatus[] rawStatuses = super.listStatus(directory);
    if (rawStatuses == null) {
      return new FileStatus[0];
    }
    return Arrays.stream(rawStatuses)
      .filter(status -> !isCurrentOrParentDirectory(status, directory))
      .map(status -> validateEntryStatus(status, directory))
      .toArray(FileStatus[]::new);
  }

  private FileStatus validateEntryStatus(FileStatus status, Path directory) {
    Path path = status.getPath();
    // the file name has been resolved already, so check that this has not led out of the directory
    if (!path.equals(FTPPathUtils.getEntryPath(getUri(), directory, path.getName()))) {
      throw new IllegalArgumentException(String.format("Invalid path '%s' in the listing of directory '%s'.",
                                                       path.toUri().getPath(), directory.toUri().getPath()));
    }
    return status;
  }

  /**
   * Some servers include the current and parent directory in a listing, ie. "." and "..".
   */
  private boolean isCurrentOrParentDirectory(FileStatus status, Path directory) {
    Path path = status.getPath();
    return status.isDirectory()
      && (path.equals(directory) || path.equals(directory.getParent()) || "..".equals(path.getName()));
  }

  @Override
  public Path getHomeDirectory() {
    try {
      return FTPPathUtils.getWorkingDirectory(super.getHomeDirectory().toString());
    } catch (IllegalArgumentException e) {
      return new Path(Path.SEPARATOR);
    }
  }
}
