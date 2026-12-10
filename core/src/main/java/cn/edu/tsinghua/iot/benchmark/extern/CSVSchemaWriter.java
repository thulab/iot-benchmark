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

package cn.edu.tsinghua.iot.benchmark.extern;

import cn.edu.tsinghua.iot.benchmark.conf.Constants;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.stream.Stream;

public class CSVSchemaWriter extends SchemaWriter {
  private static final Logger LOGGER = LoggerFactory.getLogger(CSVSchemaWriter.class);

  /** Write Schema to line */
  @Override
  public boolean writeSchema(List<DeviceSchema> deviceSchemaList) {
    try {
      Path path = Paths.get(config.getFILE_PATH());
      if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
        if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
          LOGGER.error("FILE_PATH must be a new or empty directory: {}", path);
          return false;
        }
        try (Stream<Path> entries = Files.list(path)) {
          if (entries.findAny().isPresent()) {
            LOGGER.error("FILE_PATH must be a new or empty directory: {}", path);
            return false;
          }
        }
      } else {
        Files.createDirectories(path);
      }

      Path schemaPath = path.resolve(Constants.SCHEMA_PATH);
      Files.createFile(schemaPath);
      for (DeviceSchema deviceSchema : deviceSchemaList) {
        for (Sensor sensor : deviceSchema.getSensors()) {
          SensorType sensorType = sensor.getSensorType();
          String line = deviceSchema.getDevice() + " " + sensor + " " + sensorType.ordinal() + "\n";
          Files.write(schemaPath, line.getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
        }
      }

      Path infoPath = path.resolve(Constants.INFO_PATH);
      Files.createFile(infoPath);
      Files.write(
          infoPath, config.toInfoText().getBytes(StandardCharsets.UTF_8), StandardOpenOption.WRITE);
      return true;
    } catch (IOException ioException) {
      LOGGER.error(
          "Failed to generate Schema. Please check whether " + config.getFILE_PATH() + " is empty.",
          ioException);
      return false;
    }
  }
}
