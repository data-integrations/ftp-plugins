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

import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Unit test for {@link FileSystemPropertyFilter} class.
 */
public class FileSystemPropertyFilterTest {

  @Test
  public void testUnsupportedPropertiesAreRemoved() {
    for (String name : new String[]{
      "fs.sftp.impl", "fs.sftp.impl.disable.cache", "fs.ftp.impl", " fs.sftp.impl ", "fs.sftp.keyfile",
      "fs.sftp.host", "fs.sftp.password.localhost.user", "fs.connect.timeout", "FS.FTP.TIMEOUT",
      "fs.defaultFS", "dfs.replication", "hadoop.tmp.dir", "mapreduce.input.fileinputformat.inputdir",
      "mapreduce.input.fileinputformat.split.minsize", "mapreduce.input.fileinputformat.split.maxsize.extra",
      "mapred.input.dir", "mapred.min.split.size", "yarn.log.dir", "spark.app.name", "cdap.name", "ssl.server.name",
      "io.compression.codecs", "io.serializations", "google.cloud.name", "path.tracking.path.field",
      "path.filter.regex", "schema", "parquet.compression", "avro.schema.literal", "custom.unknown"}) {
      Assert.assertEquals(name, Collections.emptyMap(),
                          FileSystemPropertyFilter.filter(Collections.singletonMap(name, "value")));
    }
  }

  @Test
  public void testAllowedPropertiesAreKept() {
    Map<String, String> properties = new HashMap<>();
    properties.put("fs.sftp.connection.max", "2");
    properties.put("fs.ftp.data.connection.mode", "PASSIVE_LOCAL_DATA_CONNECTION_MODE");
    properties.put("fs.ftp.transfer.mode", "STREAM_TRANSFER_MODE");
    properties.put("fs.ftp.timeout", "1000");
    properties.put("mapreduce.input.fileinputformat.input.dir.recursive", "true");
    properties.put("mapreduce.input.fileinputformat.input.dir.nonrecursive.ignore.subdirs", "true");
    properties.put("mapreduce.input.fileinputformat.list-status.num-threads", "4");
    properties.put("mapreduce.input.fileinputformat.split.maxsize", "1048576");
    properties.put("mapreduce.input.linerecordreader.line.maxlength", "1000");
    properties.put("mapred.input.dir.recursive", "true");
    properties.put("mapred.max.split.size", "1048576");
    properties.put("mapred.linerecordreader.maxlength", "1000");
    properties.put("textinputformat.record.delimiter", "$;");

    Assert.assertEquals(properties, FileSystemPropertyFilter.filter(properties));
    Assert.assertEquals(Collections.singletonMap("fs.sftp.connection.max", "2"),
                        FileSystemPropertyFilter.filter(
                          Collections.singletonMap(" fs.sftp.connection.max ", "2")));
  }

  @Test
  public void testVariableSubstitutionValuesAndNullOrBlankEntriesAreIgnored() {
    Assert.assertEquals(Collections.emptyMap(), FileSystemPropertyFilter.filter(null));
    Map<String, String> properties = new HashMap<>();
    properties.put(null, "value");
    properties.put("", "value");
    properties.put("   ", "value");
    properties.put("textinputformat.record.delimiter", null);
    properties.put("fs.ftp.timeout", "${user.name}");
    properties.put("mapred.max.split.size", "1${x}2");
    properties.put("fs.sftp.connection.max", "2");

    Assert.assertEquals(Collections.singletonMap("fs.sftp.connection.max", "2"),
                        FileSystemPropertyFilter.filter(properties));
  }
}
