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
import org.junit.Assert;
import org.junit.Test;

import java.net.URI;

/**
 * Unit test for {@link FTPPathUtils} class.
 */
public class FTPPathUtilsTest {

  private static final String SERVER = "sftp://user:password@localhost:22";

  @Test
  public void testEntryPath() {
    String[] names = {"data.csv", "sales (2026) #1.csv", "100%25.csv", "données.csv", "数据.csv", "a;b,c&d=e?.csv",
      "..."};
    for (String directory : new String[]{"/", "/dir", "/a b/c#d", "/C:/Users/user"}) {
      for (String name : names) {
        Path path = FTPPathUtils.getEntryPath(URI.create(SERVER + "/any"), new Path(SERVER + directory), name);

        Assert.assertEquals(name, path.getName());
        Assert.assertEquals(new Path(SERVER + directory), path.getParent());
        // paths are passed on as text
        Assert.assertEquals(path, new Path(path.toString()));
      }
    }
  }

  @Test
  public void testEntryPathOfDirectoryWithoutScheme() {
    Assert.assertEquals(new Path(SERVER + "/dir/data.csv"),
                        FTPPathUtils.getEntryPath(URI.create(SERVER), new Path("/dir"), "data.csv"));
  }

  @Test
  public void testEntryPathNormalizesEmptyAndTrailingSlashParents() {
    Assert.assertEquals(new Path("ftp://localhost:21/data.csv"),
                        FTPPathUtils.getEntryPath(URI.create("ftp://localhost:21"),
                                                  new Path(URI.create("ftp://localhost:21")), "data.csv"));
    Assert.assertEquals(new Path(SERVER + "/dir/data.csv"),
                        FTPPathUtils.getEntryPath(URI.create(SERVER),
                                                  new Path(URI.create(SERVER + "/dir/")), "data.csv"));
    Assert.assertEquals(new Path(SERVER + "/dir/data.csv"),
                        FTPPathUtils.getEntryPath(URI.create(SERVER),
                                                  new Path(URI.create(SERVER + "/dir//")), "data.csv"));
  }

  @Test
  public void testInvalidEntryNames() {
    String[] names = {null, "", ".", "..", "/", "a/b.csv", "../data.csv", "/dir/data.csv", "//dir/data.csv", "a\\b.csv",
      "10:30.csv", "foo:bar.csv", "foo://bar/data.csv", "a\u0000b.csv", "a\tb.csv", "a\r\nb.csv", "a\u007Fb.csv"};
    for (String name : names) {
      try {
        Path path = FTPPathUtils.getEntryPath(URI.create(SERVER), new Path(SERVER + "/dir"), name);
        Assert.fail(String.format("Expected an error for '%s', but got %s", name, path));
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid file name '"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("in directory '/dir'"));
        Assert.assertFalse(e.getMessage(), e.getMessage().matches("(?s).*\\p{Cntrl}.*"));
      }
    }
  }

  @Test
  public void testWorkingDirectory() {
    for (String path : new String[]{"/", "/home/user", "/C:/Users/user", "/a b/c", "/dir/.hidden"}) {
      Assert.assertEquals(path, FTPPathUtils.getWorkingDirectory(path).toString());
    }
    Assert.assertEquals("/C:/Users/user", FTPPathUtils.getWorkingDirectory("C:/Users/user").toString());
    for (String path : new String[]{null, "", "library", "'USER.'", "C:\\Users", "foo://bar/dir", "//bar/dir",
      "/.", "/dir/.", "/dir/./a", "/a/../b", "/a\\b", "/a\nb"}) {
      Assert.assertEquals("/", FTPPathUtils.getWorkingDirectory(path).toString());
    }
  }

  @Test
  public void testRealPath() {
    for (String path : new String[]{"/data.csv", "/C:/Users/user/data.csv", "/2026-12-29T10:30/data.csv",
      "/dir/.hidden"}) {
      Path realPath = FTPPathUtils.getRealPath(path);

      Assert.assertEquals(path, realPath.toString());
      Assert.assertNull(realPath.toUri().getScheme());
      Assert.assertNull(realPath.toUri().getAuthority());
    }
    Path windowsPath = FTPPathUtils.getRealPath("C:/Users/user/data.csv");
    Assert.assertEquals("/C:/Users/user/data.csv", windowsPath.toString());
    Assert.assertNull(windowsPath.toUri().getScheme());
    for (String path : new String[]{null, "", "data.csv", "foo://bar/data.csv", "//bar/data.csv", "/.", "/dir/.",
      "/dir/./data.csv", "/dir/../data.csv", "/dir/..", "/dir\\data.csv", "/dir/a\u0000b.csv", "C:relative.csv",
      "C:/dir/./data.csv", "C:/dir/../data.csv", "1:/data.csv"}) {
      try {
        Path result = FTPPathUtils.getRealPath(path);
        Assert.fail(String.format("Expected an error for '%s', but got %s", path, result));
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().startsWith("Invalid path '"));
      }
    }
  }
}
