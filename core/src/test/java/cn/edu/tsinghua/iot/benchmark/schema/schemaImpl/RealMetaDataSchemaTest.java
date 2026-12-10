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

package cn.edu.tsinghua.iot.benchmark.schema.schemaImpl;

import cn.edu.tsinghua.iot.benchmark.BenchmarkTestBase;
import cn.edu.tsinghua.iot.benchmark.conf.Constants;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Unit test for {@link RealMetaDataSchema}'s {@code getAllFiles} walk, the most path-sensitive part
 * of real-data-set schema loading. A real data set lays out one directory per device ({@code
 * <root>/<device>/<file>.csv}) alongside top-level {@code schema.txt}/{@code info.txt} metadata.
 * The walk must key every data file by its parent-directory device name and skip the two metadata
 * files.
 */
public class RealMetaDataSchemaTest extends BenchmarkTestBase {

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private File writeDeviceFile(String device) throws IOException {
    // getAllFiles maps device -> path purely from directory structure; file content is never read.
    File deviceDir = folder.newFolder(device);
    File csv = new File(deviceDir, "BigBatch_0.csv");
    assertTrue(csv.createNewFile());
    return csv;
  }

  @Test
  public void getAllFilesKeepsAllOrderedDeviceFilesAndSkipsMetadata() throws Exception {
    File d0 = writeDeviceFile("d_0");
    File d1 = writeDeviceFile("d_1");
    File d0Last = new File(d0.getParentFile(), "BigBatch_10.csv");
    File d0Next = new File(d0.getParentFile(), "BigBatch_2.csv");
    assertTrue(d0Last.createNewFile());
    assertTrue(d0Next.createNewFile());
    // Metadata files live at the data-set root and must not be mistaken for device data files.
    assertTrue(new File(folder.getRoot(), Constants.SCHEMA_PATH).createNewFile());
    assertTrue(new File(folder.getRoot(), Constants.INFO_PATH).createNewFile());

    Map<String, List<String>> files = RealMetaDataSchema.getAllFiles(folder.getRoot().toPath());
    assertEquals(2, files.size());
    assertEquals(
        Arrays.asList(d0.getAbsolutePath(), d0Next.getAbsolutePath(), d0Last.getAbsolutePath()),
        files.get("d_0"));
    assertEquals(Collections.singletonList(d1.getAbsolutePath()), files.get("d_1"));
  }
}
