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

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.schema.MetaDataSchema;
import cn.edu.tsinghua.iot.benchmark.schema.MetaUtil;
import cn.edu.tsinghua.iot.benchmark.source.CSVSchemaReader;
import cn.edu.tsinghua.iot.benchmark.source.SchemaReader;
import cn.edu.tsinghua.iot.benchmark.utils.CommonAlgorithms;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.stream.Stream;

public class RealMetaDataSchema extends MetaDataSchema {

  private static final Logger LOGGER = LoggerFactory.getLogger(RealMetaDataSchema.class);
  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  @Override
  protected boolean createMetaDataSchema() {
    SchemaReader schemaReader = new CSVSchemaReader();
    String pathStr = config.getFILE_PATH();
    Path path = Paths.get(pathStr);
    // Check the existence of dataset
    if (!Files.isDirectory(path)) {
      LOGGER.error("Dataset directory does not exist: {}", path);
      return false;
    }
    // Check the validation of config between benchmark and dataset
    if (!config.isIS_COPY_MODE() && !schemaReader.checkDataSet()) {
      LOGGER.error("There are difference between benchmark and dataset");
      return false;
    }
    // Load file from dataset
    Map<String, List<String>> files = getAllFiles(path);
    LOGGER.info("Total files: {}", files.values().stream().mapToInt(List::size).sum());

    // Load sensor type from dataset
    Map<String, List<Sensor>> deviceSchemaMap = schemaReader.getDeviceSchemaList();
    List<DeviceSchema> deviceSchemaList = new ArrayList<>();
    for (Map.Entry<String, List<Sensor>> device : deviceSchemaMap.entrySet()) {
      String deviceName = device.getKey();
      List<Sensor> sensors = device.getValue();
      DeviceSchema deviceSchema =
          new DeviceSchema(deviceName, sensors, MetaUtil.getTags(deviceName));
      NAME_DATA_SCHEMA.put(deviceName, deviceSchema);
      GROUPS.add(deviceSchema.getGroup());
      deviceSchemaList.add(deviceSchema);
    }

    // Split into client And store Type
    for (int i = 0; i < deviceSchemaList.size(); i++) {
      int schemaClientId = i % config.getSCHEMA_CLIENT_NUMBER();
      int dataClientId = i % config.getDATA_CLIENT_NUMBER();
      DeviceSchema deviceSchema = deviceSchemaList.get(i);
      if (!SCHEMA_CLIENT_DATA_SCHEMA.containsKey(schemaClientId)) {
        SCHEMA_CLIENT_DATA_SCHEMA.put(schemaClientId, new ArrayList<>());
      }
      if (!DATA_CLIENT_DATA_SCHEMA.containsKey(dataClientId)) {
        DATA_CLIENT_DATA_SCHEMA.put(dataClientId, new ArrayList<>());
      }
      SCHEMA_CLIENT_DATA_SCHEMA.get(schemaClientId).add(deviceSchema);
      DATA_CLIENT_DATA_SCHEMA.get(dataClientId).add(deviceSchema);
    }

    // Split data files into data client
    List<List<String>> clientFiles = new ArrayList<>();
    for (int i = 0; i < config.getDATA_CLIENT_NUMBER(); i++) {
      clientFiles.add(new ArrayList<>());
    }
    Map<Integer, Integer> deviceDistributionForDataClient =
        CommonAlgorithms.distributeDevicesToClients(
            config.getDEVICE_NUMBER(), config.getDATA_CLIENT_NUMBER());
    List<Integer> deviceIds = MetaUtil.sortDeviceId();
    int index = 0;
    for (int clientId = 0; clientId < config.getDATA_CLIENT_NUMBER(); clientId++) {
      int fileNumber = deviceDistributionForDataClient.get(clientId);
      for (int fileId = 0; fileId < fileNumber; fileId++, index++) {
        String device = config.getDEVICE_NAME_PREFIX() + MetaUtil.getDeviceId(deviceIds.get(index));
        List<String> deviceFiles = files.getOrDefault(device, Collections.emptyList());
        if (!deviceFiles.isEmpty() && !deviceSchemaMap.containsKey(device)) {
          LOGGER.error("Dataset has CSV files but no schema for {}", device);
          return false;
        }
        clientFiles.get(clientId).addAll(deviceFiles);
      }
    }
    if (clientFiles.stream().allMatch(List::isEmpty)) {
      LOGGER.error("No device CSV files in dataset directory {}", path);
      return false;
    }
    MetaUtil.setClientFiles(clientFiles);
    return true;
  }

  static Map<String, List<String>> getAllFiles(Path root) {
    Map<String, List<String>> files = new LinkedHashMap<>();
    try (Stream<Path> entries = Files.walk(root)) {
      entries
          .filter(path -> !root.equals(path.getParent()))
          .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
          .filter(path -> path.getFileName().toString().endsWith(".csv"))
          .sorted(
              Comparator.comparingInt((Path path) -> path.getFileName().toString().length())
                  .thenComparing(Path::compareTo))
          .forEach(
              path ->
                  files
                      .computeIfAbsent(
                          path.getParent().getFileName().toString(), device -> new ArrayList<>())
                      .add(path.toAbsolutePath().toString()));
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot list dataset files under " + root, e);
    }
    return files;
  }
}
