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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DedupToolTest {

  private static final String GROUP = DedupTool.PROJECT_GROUP_ID;
  private static final String VERSION = "1.0.0";

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  // ---------- isProjectJar ----------

  @Test
  public void isProjectJarDetectsModuleJar() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path jar = moduleJar(dir, "iotdb-2.0-1.0.0.jar", "iotdb-2.0");
    assertTrue(DedupTool.isProjectJar(jar));
    assertTrue(DedupTool.isProjectJar(moduleJar(dir, "core-1.0.0.jar", "core")));
  }

  @Test
  public void isProjectJarChecksEveryPomEntry() throws IOException {
    Path dir = folder.newFolder().toPath();
    // 第一个 entry 的 groupId 不符时不能直接判定为第三方 jar，要看完剩余条目
    Path jar =
        jarWithPoms(
            dir,
            "influxdb-1.0.0.jar",
            new String[] {"other.group", "first"},
            new String[] {GROUP, "influxdb"});
    assertTrue(DedupTool.isProjectJar(jar));
  }

  @Test
  public void isProjectJarReturnsFalseForForeignGroupId() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path jar = jarWithPoms(dir, "gson-2.8.9.jar", new String[] {"com.google.code.gson", "gson"});
    assertFalse(DedupTool.isProjectJar(jar));
  }

  @Test
  public void isProjectJarReturnsFalseForNonZip() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path file = Files.write(dir.resolve("fastutil-8.5.12.jar"), "not a zip".getBytes(UTF_8));
    assertFalse(DedupTool.isProjectJar(file));
  }

  // ---------- decide ----------

  @Test
  public void loggingJarsNeverPromoted() throws IOException {
    Path dir = folder.newFolder().toPath();
    for (String name :
        Arrays.asList(
            "slf4j-api-2.0.9.jar",
            "logback-core-1.3.16.jar",
            "log4j-1.2.17.jar",
            "reload4j-1.2.25.jar")) {
      Path a = Files.write(dir.resolve("a-" + name), "x".getBytes(UTF_8));
      Path b = Files.write(dir.resolve("b-" + name), "x".getBytes(UTF_8));
      assertEquals(
          name,
          DedupTool.PromoteDecision.LOGGING,
          DedupTool.decide(name, Arrays.asList(a, b), false));
    }
  }

  @Test
  public void projectJarIsNotPromotedEvenIfDuplicated() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path a = moduleJar(dir, "influxdb-1.0.0.jar", "influxdb");
    Path b = moduleJar(folder.newFolder().toPath(), "influxdb-1.0.0.jar", "influxdb");
    assertEquals(
        DedupTool.PromoteDecision.PROJECT_JAR,
        DedupTool.decide("influxdb-1.0.0.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void thirdPartyJarInTwoModulesIsPromoted() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path a = Files.write(dir.resolve("gson-2.8.9.jar"), "same-content".getBytes(UTF_8));
    Path b = Files.write(dir.resolve("gson-copy.jar"), "same-content".getBytes(UTF_8));
    assertEquals(
        DedupTool.PromoteDecision.PROMOTE,
        DedupTool.decide("gson-2.8.9.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void thirdPartyJarWithDifferentContentIsNotPromoted() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path a = Files.write(dir.resolve("gson-2.8.9.jar"), "version-a".getBytes(UTF_8));
    Path b = Files.write(dir.resolve("gson-copy.jar"), "version-b".getBytes(UTF_8));
    assertEquals(
        DedupTool.PromoteDecision.DIFFERENT_CONTENT,
        DedupTool.decide("gson-2.8.9.jar", Arrays.asList(a, b), false));
  }

  @Test
  public void inCoreAndSingleCopyAreNotPromoted() throws IOException {
    Path dir = folder.newFolder().toPath();
    Path a = Files.write(dir.resolve("gson-2.8.9.jar"), "x".getBytes(UTF_8));
    Path b = Files.write(dir.resolve("gson-copy.jar"), "x".getBytes(UTF_8));
    assertEquals(
        DedupTool.PromoteDecision.IN_CORE,
        DedupTool.decide("gson-2.8.9.jar", Arrays.asList(a, b), true));
    assertEquals(
        DedupTool.PromoteDecision.TOO_FEW,
        DedupTool.decide("gson-2.8.9.jar", Arrays.asList(a), false));
  }

  // ---------- dedup 端到端 ----------

  @Test
  public void dedupKeepsModuleJarsAndPromotesSharedThirdParty() throws IOException {
    Path lib = folder.newFolder("lib").toPath();
    Path core = moduleDir(lib, "core");
    Path iotdb = moduleDir(lib, "iotdb-2.0");
    Path influxdb = moduleDir(lib, "influxdb");

    Files.write(core.resolve("core-1.0.0.jar"), "core".getBytes(UTF_8));
    Files.write(core.resolve("commons-lang3-3.12.0.jar"), "lang".getBytes(UTF_8));
    // 与 lib/core 同名同内容：删除模块目录副本
    Files.write(iotdb.resolve("commons-lang3-3.12.0.jar"), "lang".getBytes(UTF_8));
    Files.write(influxdb.resolve("commons-lang3-3.12.0.jar"), "lang".getBytes(UTF_8));
    // 模块 A 依赖模块 B：B 的产物出现在两个目录，只能去重、绝不提升
    moduleJar(iotdb, "influxdb-1.0.0.jar", "influxdb");
    moduleJar(influxdb, "influxdb-1.0.0.jar", "influxdb");
    // 第三方共享库：提升到 core，删除各模块副本
    Files.write(iotdb.resolve("gson-2.8.9.jar"), "gson".getBytes(UTF_8));
    Files.write(influxdb.resolve("gson-2.8.9.jar"), "gson".getBytes(UTF_8));

    DedupTool.dedup(lib);

    assertTrue(Files.exists(core.resolve("gson-2.8.9.jar")));
    assertFalse(Files.exists(iotdb.resolve("gson-2.8.9.jar")));
    assertFalse(Files.exists(influxdb.resolve("gson-2.8.9.jar")));
    assertFalse(Files.exists(iotdb.resolve("commons-lang3-3.12.0.jar")));
    assertFalse(Files.exists(influxdb.resolve("commons-lang3-3.12.0.jar")));
    assertTrue(Files.exists(iotdb.resolve("influxdb-1.0.0.jar")));
    assertTrue(Files.exists(influxdb.resolve("influxdb-1.0.0.jar")));
    assertFalse(Files.exists(core.resolve("influxdb-1.0.0.jar")));
  }

  // ---------- verify ----------

  @Test
  public void verifyPassesForCompleteLib() throws IOException {
    Path lib = completeLib();
    Path zip =
        zipWith(
            folder.newFolder().toPath(),
            "iot-benchmark-all-in-one/lib/core/core-1.0.0.jar",
            "iot-benchmark-all-in-one/lib/iotdb-2.0/iotdb-2.0-1.0.0.jar");
    assertTrue(DedupTool.verifyProblems(lib, VERSION, zip).isEmpty());
  }

  @Test
  public void verifyFailsWhenModuleJarMissing() throws IOException {
    Path lib = completeLib();
    Files.delete(lib.resolve("iotdb-2.0/iotdb-2.0-1.0.0.jar"));
    Path zip =
        zipWith(folder.newFolder().toPath(), "iot-benchmark-all-in-one/lib/core/core-1.0.0.jar");
    assertTrue(
        DedupTool.verifyProblems(lib, VERSION, zip).stream()
            .anyMatch(problem -> problem.contains("iotdb-2.0-1.0.0.jar")));
  }

  @Test
  public void verifyFailsWhenCoreHasForeignModuleJar() throws IOException {
    Path lib = completeLib();
    moduleJar(lib.resolve("core"), "influxdb-1.0.0.jar", "influxdb");
    Path zip =
        zipWith(
            folder.newFolder().toPath(),
            "iot-benchmark-all-in-one/lib/core/core-1.0.0.jar",
            "iot-benchmark-all-in-one/lib/iotdb-2.0/iotdb-2.0-1.0.0.jar");
    assertTrue(
        DedupTool.verifyProblems(lib, VERSION, zip).stream()
            .anyMatch(problem -> problem.contains("lib/core 混入模块产物")));
  }

  @Test
  public void verifyFailsWhenZipMissingEntry() throws IOException {
    Path lib = completeLib();
    Path zip =
        zipWith(folder.newFolder().toPath(), "iot-benchmark-all-in-one/lib/core/core-1.0.0.jar");
    assertTrue(
        DedupTool.verifyProblems(lib, VERSION, zip).stream()
            .anyMatch(problem -> problem.contains("zip 缺少 lib/iotdb-2.0/iotdb-2.0-1.0.0.jar")));
  }

  @Test
  public void verifyFailsWhenZipDoesNotExist() throws IOException {
    Path lib = completeLib();
    Path missingZip = folder.getRoot().toPath().resolve("absent.zip");
    assertTrue(
        DedupTool.verifyProblems(lib, VERSION, missingZip).stream()
            .anyMatch(problem -> problem.contains("zip 不存在")));
  }

  @Test
  public void verifyFailsWhenNoProjectJarDetected() throws IOException {
    Path lib = folder.newFolder("lib-foreign").toPath();
    Files.write(moduleDir(lib, "core").resolve("core-1.0.0.jar"), "x".getBytes(UTF_8));
    Path zip =
        zipWith(folder.newFolder().toPath(), "iot-benchmark-all-in-one/lib/core/core-1.0.0.jar");
    assertTrue(
        DedupTool.verifyProblems(lib, VERSION, zip).stream()
            .anyMatch(problem -> problem.contains("未检出任何本项目模块 jar")));
  }

  // ---------- helpers ----------

  /** 完整 lib：core 与 iotdb-2.0 各持有自己的项目 jar，均带 pom.properties。 */
  private Path completeLib() throws IOException {
    Path lib = folder.newFolder("lib-complete").toPath();
    moduleJar(moduleDir(lib, "core"), "core-1.0.0.jar", "core");
    moduleJar(moduleDir(lib, "iotdb-2.0"), "iotdb-2.0-1.0.0.jar", "iotdb-2.0");
    return lib;
  }

  private static Path moduleDir(Path lib, String name) throws IOException {
    return Files.createDirectories(lib.resolve(name));
  }

  /** 带 cn.edu.tsinghua pom.properties 的模块产物 jar。 */
  private static Path moduleJar(Path dir, String name, String artifactId) throws IOException {
    return jarWithPoms(dir, name, new String[] {GROUP, artifactId});
  }

  /** 一次写完 manifest 与每个 pom.properties，避免 zip 追加导致的入口/中央目录不一致。 */
  private static Path jarWithPoms(Path dir, String name, String[]... poms) throws IOException {
    Path jar = dir.resolve(name);
    try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(jar))) {
      out.putNextEntry(new ZipEntry("META-INF/MANIFEST.MF"));
      out.write("Manifest-Version: 1.0\n".getBytes(UTF_8));
      out.closeEntry();
      for (String[] pom : poms) {
        String groupId = pom[0];
        String artifactId = pom[1];
        out.putNextEntry(
            new ZipEntry("META-INF/maven/" + groupId + "/" + artifactId + "/pom.properties"));
        out.write(
            ("groupId=" + groupId + "\nartifactId=" + artifactId + "\nversion=1.0.0\n")
                .getBytes(UTF_8));
        out.closeEntry();
      }
    }
    return jar;
  }

  private static Path zipWith(Path dir, String... entryNames) throws IOException {
    Path zip = dir.resolve("all-in-one.zip");
    try (ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(zip))) {
      for (String name : entryNames) {
        out.putNextEntry(new ZipEntry(name));
        out.write(name.getBytes(UTF_8));
        out.closeEntry();
      }
    }
    return zip;
  }
}
