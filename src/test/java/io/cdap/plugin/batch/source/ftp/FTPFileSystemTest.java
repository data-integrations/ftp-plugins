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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockftpserver.core.command.CommandNames;
import org.mockftpserver.stub.StubFtpServer;
import org.mockftpserver.stub.command.ListCommandHandler;
import org.mockftpserver.stub.command.PwdCommandHandler;
import org.mockftpserver.stub.command.RetrCommandHandler;
import org.mockftpserver.stub.command.SystCommandHandler;

import java.io.IOException;

/**
 * Unit test for {@link FTPFileSystem} class.
 */
public class FTPFileSystemTest {

  private static final String DIRECTORY_ENTRY_PREFIX = "drwxr-xr-x 1 user group 0 Jan 01 00:00 ";
  private static final String DIRECTORY_ENTRY = DIRECTORY_ENTRY_PREFIX + "dir\r\n";
  private static final String FILE_ENTRY_PREFIX = "-rw-r--r-- 1 user group 5 Jan 01 00:00 ";

  private StubFtpServer ftpServer;

  @Before
  public void setup() {
    ftpServer = new StubFtpServer();
    ftpServer.setServerControlPort(0);
    ((SystCommandHandler) ftpServer.getCommandHandler(CommandNames.SYST)).setSystemName("UNIX");
    setWorkingDirectory("/");
    ftpServer.start();
  }

  @After
  public void teardown() {
    ftpServer.stop();
  }

  @Test
  public void testListStatusReturnsPathsInListedDirectory() throws Exception {
    for (String name : new String[]{"data.csv", "sales (2026) #1.csv", "100%25.csv"}) {
      Assert.assertEquals(new Path(getDirectory(), name), listFile(name).getPath());
    }
  }

  @Test
  public void testListStatusReturnsFile() throws Exception {
    setListing(FILE_ENTRY_PREFIX + "data.csv");
    Path file = new Path(getDirectory().getParent(), "data.csv");

    FileStatus[] statuses = createFileSystem().listStatus(file);

    Assert.assertEquals(1, statuses.length);
    Assert.assertEquals(file, statuses[0].getPath());
    Assert.assertTrue(statuses[0].isFile());
  }

  @Test
  public void testListStatusReportsUnsupportedNames() throws Exception {
    for (String name : new String[]{"12/28 sales.csv", "../data.csv", "a\\b.csv", "10:30.csv", "foo://bar/data.csv",
      "a\tb.csv"}) {
      try {
        Path path = listFile(name).getPath();
        Assert.fail(String.format("Expected an error for '%s', but got %s", name, path));
      } catch (IllegalArgumentException e) {
        // expected
      }
    }
  }

  @Test
  public void testListStatusSkipsCurrentAndParentDirectory() throws Exception {
    setListing(DIRECTORY_ENTRY_PREFIX + ".\r\n" + DIRECTORY_ENTRY_PREFIX + "..\r\n" + FILE_ENTRY_PREFIX + "data.csv");

    FileStatus[] statuses = createFileSystem().listStatus(getDirectory());

    Assert.assertEquals(2, statuses.length);
    Assert.assertEquals("dir", statuses[0].getPath().getName());
    Assert.assertEquals("data.csv", statuses[1].getPath().getName());
  }

  @Test
  public void testWorkingDirectoryDoesNotChangeAbsolutePath() throws Exception {
    for (String workingDirectory : new String[]{"/C:/Users/user", "library", "foo://bar/dir", "../.."}) {
      setWorkingDirectory(workingDirectory);

      Assert.assertEquals(new Path(getDirectory(), "data.csv"), listFile("data.csv").getPath());
      if (!"/C:/Users/user".equals(workingDirectory)) {
        FTPFileSystem fileSystem = createFileSystem();
        Assert.assertEquals(new Path("/"), fileSystem.getHomeDirectory());
        Assert.assertEquals(new Path(getDirectory(), "data.csv"),
                            fileSystem.listStatus(new Path("dir"))[1].getPath());
        Assert.assertEquals(new Path(getDirectory(), "data.csv"),
                            fileSystem.getFileStatus(new Path("dir/data.csv")).getPath());
        ((RetrCommandHandler) ftpServer.getCommandHandler(CommandNames.RETR)).setFileContents("hello");
        try (FSDataInputStream stream = fileSystem.open(new Path("dir/data.csv"))) {
          byte[] content = new byte["hello".length()];
          stream.readFully(content);
          Assert.assertEquals("hello", new String(content, "UTF-8"));
        }
      }
    }
    for (String workingDirectory : new String[]{"", "C:\\Users"}) {
      setWorkingDirectory(workingDirectory);
      Assert.assertEquals(new Path("/"), createFileSystem().getHomeDirectory());
    }
    setWorkingDirectory("/C:/Users/user");
    Assert.assertEquals(new Path("/C:/Users/user"), createFileSystem().getHomeDirectory());
  }

  @Test
  public void testListStatusRejectsFileEntryNamedLikeDirectory() throws Exception {
    for (String name : new String[]{".", "/dir"}) {
      setListing(FILE_ENTRY_PREFIX + name);
      try {
        FileStatus[] statuses = createFileSystem().listStatus(getDirectory());
        Assert.fail(String.format("Expected an error for file entry '%s', but got %d entries", name, statuses.length));
      } catch (IllegalArgumentException expected) {
        // expected
      }
    }
  }

  @Test
  public void testOpen() throws Exception {
    setListing(FILE_ENTRY_PREFIX + "data.csv");
    ((RetrCommandHandler) ftpServer.getCommandHandler(CommandNames.RETR)).setFileContents("hello");

    try (FSDataInputStream stream = createFileSystem().open(new Path(getDirectory(), "data.csv"))) {
      byte[] content = new byte["hello".length()];
      stream.readFully(content);
      Assert.assertEquals("hello", new String(content, "UTF-8"));
    }
  }

  @Test
  public void testPathOfOtherServerIsRejected() throws Exception {
    FTPFileSystem fileSystem = createFileSystem();
    Path path = new Path("ftp://example.com/dir/data.csv");

    for (int i = 0; i < 3; i++) {
      try {
        Object result = i == 0 ? fileSystem.open(path)
          : i == 1 ? fileSystem.getFileStatus(path) : fileSystem.listStatus(path);
        Assert.fail("Expected an error, but got " + result);
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Wrong FS"));
      }
    }
  }

  /**
   * Lists a directory that contains a file with the given name and returns the status of that file.
   */
  private FileStatus listFile(String name) throws IOException {
    setListing(FILE_ENTRY_PREFIX + name);
    return createFileSystem().listStatus(getDirectory())[1];
  }

  private void setListing(String listing) {
    // the stub returns the same listing for every directory, so it has to include the directory itself
    ((ListCommandHandler) ftpServer.getCommandHandler(CommandNames.LIST))
      .setDirectoryListing(DIRECTORY_ENTRY + listing);
  }

  private void setWorkingDirectory(String path) {
    ((PwdCommandHandler) ftpServer.getCommandHandler(CommandNames.PWD)).setDirectory(path);
  }

  private FTPFileSystem createFileSystem() throws IOException {
    Configuration conf = new Configuration(false);
    conf.set("fs.ftp.user.localhost", "user");
    conf.set("fs.ftp.password.localhost", "password");
    FTPFileSystem fileSystem = new FTPFileSystem();
    fileSystem.initialize(getDirectory().toUri(), conf);
    return fileSystem;
  }

  private Path getDirectory() {
    return new Path(String.format("ftp://localhost:%d/dir", ftpServer.getServerControlPort()));
  }
}
