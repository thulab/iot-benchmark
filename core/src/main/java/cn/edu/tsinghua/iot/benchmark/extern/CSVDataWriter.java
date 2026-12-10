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

import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import com.opencsv.CSVWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

public class CSVDataWriter extends DataWriter {

  private static final Logger LOGGER = LoggerFactory.getLogger(CSVDataWriter.class);

  @Override
  public boolean writeBatch(IBatch batch, long insertLoopIndex) throws Exception {
    while (true) {
      String device = batch.getDeviceSchema().getDevice();
      try {
        Path root = Path.of(config.getFILE_PATH()).toAbsolutePath().normalize();
        Path dirFile = root.resolve(device).normalize();
        if (!root.equals(dirFile.getParent())) {
          throw new IllegalArgumentException("Invalid dataset device name: " + device);
        }
        if (!Files.exists(dirFile, LinkOption.NOFOLLOW_LINKS)) {
          Files.createDirectory(dirFile);
        } else if (!Files.isDirectory(dirFile, LinkOption.NOFOLLOW_LINKS)) {
          throw new IOException("Device output path is not a directory: " + dirFile);
        }
        Path dataFile =
            dirFile.resolve("BigBatch_" + (insertLoopIndex / config.getBIG_BATCH_SIZE()) + ".csv");
        List<Sensor> sensors = batch.getDeviceSchema().getSensors();
        try (CSVWriter writer =
            new CSVWriter(
                Files.newBufferedWriter(
                    dataFile,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND,
                    LinkOption.NOFOLLOW_LINKS))) {
          String[] row = new String[sensors.size() + 1];
          row[0] = "Sensor";
          for (int i = 0; i < sensors.size(); i++) {
            row[i + 1] = sensors.get(i).getName();
          }
          writer.writeNext(row);
          for (Record record : batch.getRecords()) {
            row[0] = Long.toString(record.getTimestamp());
            for (int i = 0; i < sensors.size(); i++) {
              Object value = record.getRecordDataValue().get(i);
              row[i + 1] = value == null ? null : value.toString();
            }
            writer.writeNext(row);
          }
          if (writer.checkError()) {
            throw new IOException("Cannot write dataset file " + dataFile, writer.getException());
          }
        }
      } catch (IOException ioException) {
        LOGGER.error("Cannot write dataset batch for {}", device, ioException);
        return false;
      }
      if (!batch.hasNext()) {
        break;
      }
      batch.next();
    }
    batch.finishCheck();
    return true;
  }
}
