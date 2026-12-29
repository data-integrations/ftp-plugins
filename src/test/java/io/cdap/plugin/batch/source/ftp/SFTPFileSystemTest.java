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

import com.jcraft.jsch.ChannelSftp;
import com.jcraft.jsch.Session;
import com.jcraft.jsch.SftpATTRS;
import io.cdap.cdap.api.exception.ProgramFailureException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.lang.reflect.Field;
import java.net.URI;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Vector;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit test for {@link SFTPFileSystem} class.
 */
public class SFTPFileSystemTest {

  private static final String SERVER = "sftp://user:password@localhost";
  private static final Path DIRECTORY = new Path(SERVER + "/dir");

  @Test
  public void testListStatusReturnsPathsInListedDirectory() throws Exception {
    String[] names = {"data.csv", "sales (2026) #1.csv", "100%25.csv", "données.csv"};

    FileStatus[] statuses = createFileSystem(names).listStatus(DIRECTORY);

    Assert.assertEquals(names.length, statuses.length);
    for (int i = 0; i < names.length; i++) {
      Assert.assertEquals(new Path(DIRECTORY, names[i]), statuses[i].getPath());
    }
  }

  @Test
  public void testListStatusReportsUnsupportedNames() throws Exception {
    for (String name : new String[]{"12/28 sales.csv", "../data.csv", "a\\b.csv", "10:30.csv", "foo://bar/data.csv",
      "a\nb.csv"}) {
      try {
        FileStatus[] statuses = createFileSystem("data.csv", name).listStatus(DIRECTORY);
        Assert.fail(String.format("Expected an error for '%s', but got %s", name, statuses[1].getPath()));
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid file name '"));
      }
    }
  }

  @Test
  public void testListStatusSkipsCurrentAndParentDirectory() throws Exception {
    FileStatus[] statuses = createFileSystem(".", "..", "data.csv").listStatus(DIRECTORY);

    Assert.assertEquals(1, statuses.length);
    Assert.assertEquals("data.csv", statuses[0].getPath().getName());
  }

  @Test
  public void testListStatusFollowsLink() throws Exception {
    Map<String, String> links = Collections.singletonMap("latest.csv", "/dir/data.csv");

    FileStatus[] statuses = createFileSystem("/", links, "latest.csv", "data.csv").listStatus(DIRECTORY);

    Assert.assertEquals(new Path(DIRECTORY, "latest.csv"), statuses[0].getPath());
    Assert.assertEquals("data.csv".length(), statuses[0].getLen());
  }

  @Test
  public void testListStatusFollowsLinkUpToLimit() throws Exception {
    Map<String, String> links = new HashMap<>();
    String[] names = new String[17];
    for (int i = 0; i < 16; i++) {
      names[i] = "l" + i;
      links.put(names[i], i < 15 ? "/dir/l" + (i + 1) : "/dir/data.csv");
    }
    names[16] = "data.csv";
    FileStatus[] statuses = createFileSystem("/", links, names).listStatus(DIRECTORY);
    Assert.assertEquals("data.csv".length(), statuses[0].getLen());

    Map<String, String> tooDeep = new HashMap<>(links);
    String[] tooDeepNames = new String[18];
    System.arraycopy(names, 0, tooDeepNames, 0, 16);
    tooDeepNames[16] = "l16";
    tooDeepNames[17] = "data.csv";
    tooDeep.put("l15", "/dir/l16");
    tooDeep.put("l16", "/dir/data.csv");
    try {
      FileStatus[] result = createFileSystem("/", tooDeep, tooDeepNames).listStatus(DIRECTORY);
      Assert.fail("Expected an error for 17 links, but got " + result.length);
    } catch (ProgramFailureException e) {
      Assert.assertEquals("Too many levels of symbolic links: '/dir/l16'", e.getMessage());
    }
  }

  @Test
  public void testGetFileStatusSkipsNullEntryName() throws Exception {
    FileStatus status = createFileSystem(null, "data.csv").getFileStatus(new Path(DIRECTORY, "data.csv"));
    Assert.assertEquals(new Path(DIRECTORY, "data.csv"), status.getPath());
  }

  @Test
  public void testListStatusStopsAtLinkThatDoesNotLeadToFile() throws Exception {
    Map<String, String> links = Collections.singletonMap("latest.csv", "/dir/latest.csv");

    try {
      createFileSystem("/", links, "latest.csv").listStatus(DIRECTORY);
      Assert.fail("Expected an error for a link that the server resolves to the link itself");
    } catch (ProgramFailureException e) {
      Assert.assertEquals("Too many levels of symbolic links: '/dir/latest.csv'", e.getMessage());
    }
  }

  @Test
  public void testListStatusReportsInvalidLinkTarget() throws Exception {
    for (String target : new String[]{"data.csv", "foo://bar/data.csv", "//bar/data.csv", "/dir/.",
      "/dir/../data.csv"}) {
      Map<String, String> links = Collections.singletonMap("latest.csv", target);
      try {
        createFileSystem("/", links, "latest.csv", "data.csv").listStatus(DIRECTORY);
        Assert.fail(String.format("Expected an error for the link target '%s'", target));
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains(String.format("Invalid path '%s'", target)));
      }
    }
  }

  @Test
  public void testWorkingDirectoryDoesNotChangeAbsolutePath() throws Exception {
    for (String workingDirectory : new String[]{"/C:/Users/user", "library", "foo://bar/dir", "../..", "", null,
      "C:\\Users"}) {
      SFTPFileSystem fileSystem = createFileSystem(workingDirectory, Collections.emptyMap(), "data.csv");

      Assert.assertEquals(new Path(DIRECTORY, "data.csv"), fileSystem.listStatus(DIRECTORY)[0].getPath());
      Assert.assertEquals(new Path(DIRECTORY, "data.csv"),
                          fileSystem.getFileStatus(new Path(DIRECTORY, "data.csv")).getPath());
      if (!"/C:/Users/user".equals(workingDirectory)) {
        Assert.assertEquals(new Path("/"), fileSystem.getHomeDirectory());
        Assert.assertEquals(new Path(DIRECTORY, "data.csv"),
                            fileSystem.listStatus(new Path("dir"))[0].getPath());
      }
    }
  }

  @Test
  public void testOpen() throws Exception {
    Map<String, String> links = Collections.singletonMap("latest.csv", "/dir/data.csv");
    SFTPFileSystem fileSystem = createFileSystem("/", links, "latest.csv", "data.csv");

    try (FSDataInputStream stream = fileSystem.open(new Path(DIRECTORY, "latest.csv"))) {
      byte[] content = new byte["content of /dir/data.csv".length()];
      stream.readFully(content);
      Assert.assertEquals("content of /dir/data.csv", new String(content, "UTF-8"));
    }
  }

  @Test
  public void testOpenDisconnectsOnInvalidRealPath() throws Exception {
    AtomicInteger disconnects = new AtomicInteger();
    // non-link entry so getFileStatus succeeds and open()'s own realpath check is exercised
    Map<String, String> realPaths = Collections.singletonMap("data.csv", "foo://bar/data.csv");
    SFTPFileSystem fileSystem = createFileSystem("/", Collections.emptyMap(), realPaths, disconnects, "data.csv");

    try (FSDataInputStream stream = fileSystem.open(new Path(DIRECTORY, "data.csv"))) {
      Assert.fail("Expected an error for an invalid realpath, but got " + stream);
    } catch (IllegalArgumentException e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("Invalid path 'foo://bar/data.csv'"));
    }
    Assert.assertEquals(1, disconnects.get());
  }

  @Test
  public void testPathOfOtherServerIsRejected() throws Exception {
    SFTPFileSystem fileSystem = createFileSystem("data.csv");
    Path path = new Path("sftp://user:password@example.com/dir/data.csv");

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

  private static SFTPFileSystem createFileSystem(String... names) throws Exception {
    return createFileSystem("/", Collections.emptyMap(), names);
  }

  /**
   * Creates a file system for a server that has a single directory, which contains files with the given names.
   * The size of a file is the length of its name. Names in the links map are links to the path in the map.
   */
  private static SFTPFileSystem createFileSystem(String workingDirectory, Map<String, String> links, String... names)
    throws Exception {
    return createFileSystem(workingDirectory, links, links, new AtomicInteger(), names);
  }

  private static SFTPFileSystem createFileSystem(String workingDirectory, Map<String, String> links,
                                                 Map<String, String> realPaths, AtomicInteger disconnects,
                                                 String... names)
    throws Exception {
    ChannelSftp channel = Mockito.mock(ChannelSftp.class);
    Vector<ChannelSftp.LsEntry> files = new Vector<>();
    for (String name : names) {
      ChannelSftp.LsEntry file = createEntry(name, false);
      SftpATTRS attributes = file.getAttrs();
      Mockito.when(attributes.getSize()).thenReturn(name == null ? 0L : (long) name.length());
      Mockito.when(attributes.isLink()).thenReturn(name != null && links.containsKey(name));
      if (name != null) {
        Mockito.when(channel.realpath("/dir/" + name)).thenReturn(realPaths.getOrDefault(name, "/dir/" + name));
      }
      files.add(file);
    }
    Vector<ChannelSftp.LsEntry> root = new Vector<>();
    root.add(createEntry(DIRECTORY.getName(), true));

    Mockito.when(channel.isConnected()).thenReturn(true);
    Mockito.when(channel.getSession()).thenReturn(Mockito.mock(Session.class));
    Mockito.when(channel.pwd()).thenReturn(workingDirectory);
    Mockito.when(channel.ls("/")).thenReturn(root);
    Mockito.when(channel.ls("/dir")).thenReturn(files);
    Mockito.when(channel.get(Mockito.anyString())).thenAnswer(
      invocation -> new ByteArrayInputStream(("content of " + invocation.getArgument(0)).getBytes("UTF-8")));
    SFTPConnectionPool connectionPool = Mockito.mock(SFTPConnectionPool.class, invocation -> {
      if ("disconnect".equals(invocation.getMethod().getName())) {
        disconnects.incrementAndGet();
        return null;
      }
      return invocation.getMethod().getReturnType() == ChannelSftp.class ? channel : null;
    });

    SFTPFileSystem fileSystem = new SFTPFileSystem();
    fileSystem.initialize(URI.create(SERVER), new Configuration(false));
    Field field = SFTPFileSystem.class.getDeclaredField("connectionPool");
    field.setAccessible(true);
    field.set(fileSystem, connectionPool);
    return fileSystem;
  }

  private static ChannelSftp.LsEntry createEntry(String name, boolean isDirectory) {
    SftpATTRS attributes = Mockito.mock(SftpATTRS.class);
    Mockito.when(attributes.isDir()).thenReturn(isDirectory);
    ChannelSftp.LsEntry entry = Mockito.mock(ChannelSftp.LsEntry.class);
    Mockito.when(entry.getFilename()).thenReturn(name);
    Mockito.when(entry.getAttrs()).thenReturn(attributes);
    return entry;
  }
}
