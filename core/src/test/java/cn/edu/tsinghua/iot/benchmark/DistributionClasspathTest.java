/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package cn.edu.tsinghua.iot.benchmark;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class DistributionClasspathTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  @Test
  public void classpathUsesJavaPropertiesAndBothConfiguredAdapters() throws Exception {
    Path conf = folder.newFolder("config directory").toPath();
    Path libs = folder.newFolder("library directory").toPath();
    Files.createDirectory(libs.resolve("sqlite"));
    Files.createDirectory(libs.resolve("questdb"));
    Files.writeString(
        conf.resolve("config.properties"),
        "DB_SWITCH=SelfCheck\n  DB_SWITCH : sqlite\nIS_DOUBLE_WRITE=true\nANOTHER_DB_SWITCH=QUESTDB\n");

    assertEquals(
        String.join(
            File.pathSeparator,
            libs.resolve("sqlite") + File.separator + "*",
            libs.resolve("questdb") + File.separator + "*",
            libs.resolve("core") + File.separator + "*",
            conf.toString()),
        DistributionClasspath.databaseClasspath(conf, libs));
  }

  @Test
  public void classpathRejectsConflictingIoTDBClientVersions() throws Exception {
    Path conf = folder.newFolder("conf").toPath();
    Path libs = folder.newFolder("libs").toPath();
    Files.createDirectory(libs.resolve("iotdb-2.0"));
    Files.createDirectory(libs.resolve("iotdb-1.3"));
    Files.writeString(
        conf.resolve("config.properties"),
        "DB_SWITCH=IoTDB-200-SESSION_BY_TABLET\nIS_DOUBLE_WRITE=true\n"
            + "ANOTHER_DB_SWITCH=IoTDB-130-SESSION_BY_TABLET\n");
    assertThrows(
        IllegalArgumentException.class, () -> DistributionClasspath.databaseClasspath(conf, libs));
  }
}
