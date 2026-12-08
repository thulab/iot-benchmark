/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package cn.edu.tsinghua.iot.benchmark.allinone;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DedupToolTest {

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void loggingJarIsNeverPromoted() {
    assertTrue(DedupTool.isLoggingJar("slf4j-api-2.0.9.jar"));
    assertTrue(DedupTool.isLoggingJar("logback-core-1.3.16.jar"));
    assertTrue(DedupTool.isLoggingJar("log4j-1.2.17.jar"));
    assertTrue(DedupTool.isLoggingJar("reload4j-1.2.25.jar"));
    assertFalse(DedupTool.isLoggingJar("commons-lang3-3.12.0.jar"));
  }

  @Test
  public void projectJarIsDetectedByPomProperties() throws IOException {
    Path projectJar = createJar("influxdb-1.0.0.jar", true);
    Path thirdPartyJar = createJar("commons-lang3-3.12.0.jar", false);
    assertTrue(DedupTool.isProjectJar(projectJar));
    assertFalse(DedupTool.isProjectJar(thirdPartyJar));
  }

  @Test
  public void projectJarIsNotPromotedEvenIfDuplicated() throws IOException {
    Path a = createJar("influxdb-1.0.0.jar", true);
    Path b = createJar("influxdb-1.0.0-copy.jar", true);
    assertFalse(DedupTool.shouldPromote("influxdb-1.0.0.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void thirdPartyJarInTwoModulesIsPromoted() throws IOException {
    Path a = folder.newFile("commons-lang3-3.12.0.jar").toPath();
    Path b = folder.newFile("commons-lang3-copy-3.12.0.jar").toPath();
    Files.write(a, "same".getBytes(StandardCharsets.UTF_8));
    Files.write(b, "same".getBytes(StandardCharsets.UTF_8));
    assertTrue(DedupTool.shouldPromote("commons-lang3-3.12.0.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void thirdPartyJarWithDifferentContentIsNotPromoted() throws IOException {
    Path a = folder.newFile("gson-2.8.jar").toPath();
    Path b = folder.newFile("gson-2.9.jar").toPath();
    Files.write(a, "v28".getBytes(StandardCharsets.UTF_8));
    Files.write(b, "v29".getBytes(StandardCharsets.UTF_8));
    assertFalse(DedupTool.shouldPromote("gson-2.8.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void jarAlreadyInCoreOrSingleCopyIsNotPromoted() throws IOException {
    Path a = folder.newFile("commons-io-2.11.jar").toPath();
    Files.write(a, "single".getBytes(StandardCharsets.UTF_8));
    List<Path> single = Collections.singletonList(a);
    assertFalse(DedupTool.shouldPromote("commons-io-2.11.jar", single, false));
    assertFalse(DedupTool.shouldPromote("commons-io-2.11.jar", single, true));
  }

  @Test
  public void sameContentComparesBytesNotOnlySize() throws IOException {
    Path a = folder.newFile("a.jar").toPath();
    Path b = folder.newFile("b.jar").toPath();
    Files.write(a, "12345".getBytes(StandardCharsets.UTF_8));
    Files.write(b, "12346".getBytes(StandardCharsets.UTF_8));
    assertFalse(DedupTool.sameContent(a, b));
    Files.write(b, "12345".getBytes(StandardCharsets.UTF_8));
    assertTrue(DedupTool.sameContent(a, b));
  }

  private Path createJar(String name, boolean withProjectPomProperties) throws IOException {
    Path jar = folder.newFile(name).toPath();
    try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(jar))) {
      if (withProjectPomProperties) {
        out.putNextEntry(new ZipEntry("META-INF/maven/cn.edu.tsinghua/influxdb/pom.properties"));
        out.write(
            "groupId=cn.edu.tsinghua\nartifactId=influxdb\nversion=1.0.0\n"
                .getBytes(StandardCharsets.UTF_8));
        out.closeEntry();
      }
      out.putNextEntry(new ZipEntry("META-INF/MANIFEST.MF"));
      out.write("Manifest-Version: 1.0\n".getBytes(StandardCharsets.UTF_8));
      out.closeEntry();
    }
    return jar;
  }
}
