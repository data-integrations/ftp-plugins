/*
 * Copyright © 2021 Cask Data, Inc.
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


import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.mock.common.MockPipelineConfigurer;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.format.delimited.input.CSVInputFormatProvider;
import io.cdap.plugin.format.delimited.input.DelimitedConfig;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockftpserver.fake.FakeFtpServer;
import org.mockftpserver.fake.UserAccount;
import org.mockftpserver.fake.filesystem.DirectoryEntry;
import org.mockftpserver.fake.filesystem.FileEntry;
import org.mockftpserver.fake.filesystem.FileSystem;
import org.mockftpserver.fake.filesystem.UnixFakeFileSystem;

import java.util.HashMap;
import java.util.Map;

/**
 * Unit test for {@link FTPBatchSource.FTPBatchSourceConfig} class.
 */

public class FTPBatchSourceTest {

  private static final String USER = "user";
  private static final String PASSWORD_WITH_SPECIAL_CHARACTERS = "we:/_x^Yz @123#456!";
  private static final String PASSWORD_WITHOUT_SPECIAL_CHARACTERS = "wexYz123456";
  private static final String HOST = "localhost";
  private static final int FTP_DEFAULT_PORT = 21;
  private static final int SFTP_DEFAULT_PORT = 22;
  private static final String PATH = "/user-look-here.txt";
  private static final String FTP_PREFIX = "ftp";
  private static final String SFTP_PREFIX = "sftp";
  private static final String SFTP_CONNECTIONS = "fs.sftp.connection.max";
  private static FakeFtpServer ftpServer;
  private static int ftpServerPort;

  @BeforeClass
  public static void ftpSetup() {
    ftpServer = new FakeFtpServer();
    ftpServer.addUserAccount(new UserAccount("user", "password", "/tmp"));
    ftpServer.addUserAccount(new UserAccount("user2", PASSWORD_WITH_SPECIAL_CHARACTERS, "/tmp"));
    ftpServer.setServerControlPort(0);

    FileSystem fileSystem = new UnixFakeFileSystem();
    fileSystem.add(new DirectoryEntry("/tmp"));
    fileSystem.add(new FileEntry("/tmp/file1.txt", "hello,world"));
    fileSystem.add(new FileEntry("/tmp/file2.txt", "hello world"));
    fileSystem.add(new FileEntry("/tmp/file3.txt", "hello world"));

    ftpServer.setFileSystem(fileSystem);
    ftpServer.start();
    ftpServerPort = ftpServer.getServerControlPort();
  }

  @AfterClass
  public static void ftpTeardown() {
    ftpServer.stop();
  }

  @Test
  public void testSchemaDetection() {
    String path = String.format("ftp://user:password@%s:%d/tmp/file1.txt", HOST, ftpServerPort);
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig(path, "csv", false);
    FTPBatchSource ftpBatchSource = new FTPBatchSource(config);
    Map<String, Object> plugins = new HashMap<>();
    plugins.put("csv", new CSVInputFormatProvider(new DelimitedConfig()));
    MockPipelineConfigurer pipelineConfigurer = new MockPipelineConfigurer(null, plugins);
    ftpBatchSource.configurePipeline(pipelineConfigurer);
    Schema outputSchema = pipelineConfigurer.getOutputSchema();
    Schema expectedSchema = Schema.recordOf("text",
                                            Schema.Field.of("body_0", Schema.of(Schema.Type.STRING)),
                                            Schema.Field.of("body_1", Schema.of(Schema.Type.STRING)));
    Assert.assertEquals(expectedSchema, outputSchema);
  }

  @Test
  public void testFTPPathWithSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", FTP_PREFIX, USER,
                                       PASSWORD_WITH_SPECIAL_CHARACTERS, HOST, FTP_DEFAULT_PORT, PATH), null);
    config.validate(collector);

    final HashMap<String, String> fileSystemProperties = new HashMap<>();
    fileSystemProperties.put("fs.ftp.host", HOST);
    fileSystemProperties.put(String.format("fs.ftp.user.%s", HOST), USER);
    fileSystemProperties.put(String.format("fs.ftp.password.%s", HOST), PASSWORD_WITH_SPECIAL_CHARACTERS);
    fileSystemProperties.put("fs.ftp.host.port", String.valueOf(FTP_DEFAULT_PORT));
    Assert.assertEquals(fileSystemProperties, config.getFileSystemProperties(collector));
  }

  @Test
  public void testFTPPathWithoutSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", FTP_PREFIX, USER, PASSWORD_WITHOUT_SPECIAL_CHARACTERS,
                                       HOST, FTP_DEFAULT_PORT, PATH), null);
    config.validate(collector);
    Assert.assertEquals(config.getPathFromConfig(), config.getPath());
    Assert.assertEquals(0, config.getFileSystemProperties(collector).size());
  }

  @Test
  public void testMissingAuthInPath() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%d%s", FTP_PREFIX, HOST, FTP_DEFAULT_PORT, PATH), null);
    try {
      config.validate(collector);
      Assert.fail();
    } catch (ValidationException e) {
      Assert.assertEquals(1, e.getFailures().size());
      Assert.assertEquals(String.format("Missing authentication in url: %s.", config.getPathFromConfig()),
                          e.getFailures().get(0).getMessage());
    }
  }

  @Test
  public void testSFTPPathWithSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    final HashMap<String, String> fileSystemProperties = new HashMap<>();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", SFTP_PREFIX, USER, PASSWORD_WITH_SPECIAL_CHARACTERS,
                                       HOST, SFTP_DEFAULT_PORT, PATH), null);
    config.validate(collector);

    fileSystemProperties.put("fs.sftp.host", HOST);
    fileSystemProperties.put(String.format("fs.sftp.user.%s", HOST), USER);
    fileSystemProperties.put(String.format("fs.sftp.password.%s.%s", HOST, USER), PASSWORD_WITH_SPECIAL_CHARACTERS);
    fileSystemProperties.put("fs.sftp.host.port", String.valueOf(SFTP_DEFAULT_PORT));
    Assert.assertEquals(fileSystemProperties, config.getFileSystemProperties(collector));
    Assert.assertEquals(String.format("%s://%s:%d%s", SFTP_PREFIX, HOST, SFTP_DEFAULT_PORT, PATH), config.getPath());
  }

  @Test
  public void testSFTPPathWithoutSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", SFTP_PREFIX, USER, PASSWORD_WITHOUT_SPECIAL_CHARACTERS,
                                       HOST, SFTP_DEFAULT_PORT, PATH), null);
    config.validate(collector);
    Assert.assertEquals(config.getPathFromConfig(), config.getPath());
    Assert.assertEquals(0, config.getFileSystemProperties(collector).size());
  }

  @Test
  public void testFTPWithFileSystemProperties() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", FTP_PREFIX, USER, PASSWORD_WITHOUT_SPECIAL_CHARACTERS,
                                       HOST, FTP_DEFAULT_PORT, PATH),
                         "{\"fs.sftp.connection.max\": \"2\"}");
    config.validate(collector);
    Assert.assertEquals(config.getPathFromConfig(), config.getPath());
    Assert.assertEquals(1, config.getFileSystemProperties(collector).size());
    Assert.assertEquals("2", config.getFileSystemProperties(collector).get(SFTP_CONNECTIONS));
  }

  @Test
  public void testFTPPathWithSystemPropertiesAndSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    final HashMap<String, String> fileSystemProperties = new HashMap<>();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", FTP_PREFIX, USER, PASSWORD_WITH_SPECIAL_CHARACTERS,
                                       HOST, FTP_DEFAULT_PORT, PATH),
                         "{\"fs.sftp.connection.max\": \"2\"}");
    config.validate(collector);

    fileSystemProperties.put("fs.ftp.host", HOST);
    fileSystemProperties.put(String.format("fs.ftp.user.%s", HOST), USER);
    fileSystemProperties.put(String.format("fs.ftp.password.%s", HOST), PASSWORD_WITH_SPECIAL_CHARACTERS);
    fileSystemProperties.put("fs.ftp.host.port", String.valueOf(FTP_DEFAULT_PORT));
    fileSystemProperties.put(SFTP_CONNECTIONS, "2");
    Assert.assertEquals(5, config.getFileSystemProperties(collector).size());
    Assert.assertEquals(fileSystemProperties, config.getFileSystemProperties(collector));
  }

  @Test
  public void testSFTPPathWithSystemPropertiesAndSpecialCharactersInAuth() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    final HashMap<String, String> fileSystemProperties = new HashMap<>();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", SFTP_PREFIX, USER, PASSWORD_WITH_SPECIAL_CHARACTERS,
                                       HOST, SFTP_DEFAULT_PORT, PATH),
                         "{\"fs.sftp.connection.max\": \"2\"}");
    config.validate(collector);

    fileSystemProperties.put("fs.sftp.host", HOST);
    fileSystemProperties.put(String.format("fs.sftp.user.%s", HOST), USER);
    fileSystemProperties.put(String.format("fs.sftp.password.%s.%s", HOST, USER), PASSWORD_WITH_SPECIAL_CHARACTERS);
    fileSystemProperties.put("fs.sftp.host.port", String.valueOf(SFTP_DEFAULT_PORT));
    fileSystemProperties.put(SFTP_CONNECTIONS, "2");
    Assert.assertEquals(5, config.getFileSystemProperties(collector).size());
    Assert.assertEquals(fileSystemProperties, config.getFileSystemProperties(collector));
  }

  @Test
  public void testFileSystemsOfPluginAreUsed() {
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("%s://%s:%s@%s:%d%s", SFTP_PREFIX, USER, PASSWORD_WITHOUT_SPECIAL_CHARACTERS,
                                       HOST, SFTP_DEFAULT_PORT, PATH),
                         "{\"fs.sftp.impl\": \"org.apache.hadoop.fs.sftp.SFTPFileSystem\", " +
                           "\" fs.ftp.impl\": \"org.apache.hadoop.fs.ftp.FTPFileSystem\", \"dfs.replication\": \"1\"}");

    Map<String, String> properties = new FTPBatchSource(config).getFileSystemProperties(null);

    Map<String, String> expected = new HashMap<>();
    expected.put("fs.sftp.impl", SFTPFileSystem.class.getName());
    expected.put("fs.sftp.impl.disable.cache", "true");
    expected.put("fs.ftp.impl", FTPFileSystem.class.getName());
    expected.put("fs.ftp.impl.disable.cache", "true");
    expected.put(FileInputFormat.SPLIT_MINSIZE, Long.toString(Long.MAX_VALUE));
    Assert.assertEquals(expected, properties);
  }

  @Test
  public void testInvalidServerFTPPathConnection() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("ftp://user:password@invalid_server:%d", ftpServerPort), "");
    config.validate(collector);
    Assert.assertEquals(1, collector.getValidationFailures().size());
  }

  @Test
  public void testInvalidUsernamePasswordFTPPathConnection() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("ftp://wronguser:wrongpassword@localhost:%d", ftpServerPort), "");
    config.validate(collector);
    Assert.assertEquals(1, collector.getValidationFailures().size());
  }

  @Test
  public void testValidFTPPathConnection() {
    FailureCollector collector = new MockFailureCollector();
    FTPBatchSource.FTPBatchSourceConfig config = new FTPBatchSource.FTPBatchSourceConfig();
    config.configuration(String.format("ftp://user:password@localhost:%d", ftpServerPort), "");
    config.validate(collector);
    Assert.assertEquals(0, collector.getValidationFailures().size());
  }
}


