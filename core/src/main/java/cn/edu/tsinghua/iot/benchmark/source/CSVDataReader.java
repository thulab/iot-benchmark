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

package cn.edu.tsinghua.iot.benchmark.source;

import cn.edu.tsinghua.iot.benchmark.entity.Batch.Batch;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.schema.MetaDataSchema;
import cn.edu.tsinghua.iot.benchmark.schema.MetaUtil;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.enums.CSVReaderNullFieldIndicator;
import com.opencsv.exceptions.CsvValidationException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

public class CSVDataReader extends DataReader {

  private CSVReader reader;
  private DeviceSchema deviceSchema;

  public CSVDataReader(List<String> files) {
    super(files);
  }

  @Override
  public boolean hasNextBatch() {
    try {
      while (true) {
        if (reader == null) {
          if (currentFileIndex == files.size()) {
            return false;
          }
          currentFileName = files.get(currentFileIndex++);
          reader =
              new CSVReaderBuilder(Files.newBufferedReader(Path.of(currentFileName)))
                  .withCSVParser(
                      new CSVParserBuilder()
                          .withFieldAsNull(CSVReaderNullFieldIndicator.EMPTY_SEPARATORS)
                          .build())
                  .build();
        }
        String[] row = reader.peek();
        if (row == null) {
          close();
        } else if ("Sensor".equals(row[0])) {
          deviceSchema = parseHeader(reader.readNext());
        } else {
          if (deviceSchema == null) {
            throw new IllegalArgumentException("Expected a Sensor header before the first row");
          }
          return true;
        }
      }
    } catch (IOException | CsvValidationException | IllegalArgumentException e) {
      throw readFailure(e);
    }
  }

  @Override
  public IBatch nextBatch() {
    if (!hasNextBatch()) {
      throw new NoSuchElementException("No more dataset batches");
    }
    List<Record> records = new ArrayList<>();
    List<Sensor> sensors = deviceSchema.getSensors();
    try {
      for (String[] row = reader.peek();
          row != null
              && !"Sensor".equals(row[0])
              && records.size() < config.getBATCH_SIZE_PER_WRITE();
          row = reader.peek()) {
        reader.readNext();
        if (row.length != sensors.size() + 1) {
          throw new IllegalArgumentException("Data row does not match the Sensor header");
        }
        long timestamp = Long.parseLong(row[0]);
        List<Object> values = new ArrayList<>(sensors.size());
        for (int i = 0; i < sensors.size(); i++) {
          String value = row[i + 1];
          values.add(value == null ? null : parseValue(value, sensors.get(i)));
        }
        records.add(new Record(timestamp, values));
      }
      return new Batch(deviceSchema, records);
    } catch (IOException | CsvValidationException | RuntimeException e) {
      throw readFailure(e);
    }
  }

  private DeviceSchema parseHeader(String[] header) {
    String device = Path.of(currentFileName).toAbsolutePath().getParent().getFileName().toString();
    DeviceSchema schema = MetaDataSchema.getInstance().getDeviceSchemaByName(device);
    if (schema == null || header.length < 2) {
      throw new IllegalArgumentException("Missing device schema or sensor columns");
    }
    Map<String, Sensor> sensorsByName = new HashMap<>();
    for (Sensor sensor : schema.getSensors()) {
      sensorsByName.put(sensor.getName(), sensor);
    }
    List<Sensor> sensors = new ArrayList<>(header.length - 1);
    for (int i = 1; i < header.length; i++) {
      Sensor sensor = sensorsByName.remove(header[i]);
      if (sensor == null) {
        throw new IllegalArgumentException("Unknown or repeated sensor column");
      }
      sensors.add(sensor);
    }
    return new DeviceSchema(device, sensors, MetaUtil.getTags(device));
  }

  private Object parseValue(String value, Sensor sensor) {
    switch (sensor.getSensorType()) {
      case BOOLEAN:
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
          throw new IllegalArgumentException("Invalid boolean value");
        }
        return Boolean.parseBoolean(value);
      case INT32:
        return Integer.parseInt(value);
      case INT64:
      case TIMESTAMP:
        return Long.parseLong(value);
      case FLOAT:
        return Float.parseFloat(value);
      case DOUBLE:
        return Double.parseDouble(value);
      case TEXT:
      case STRING:
      case BLOB:
        return value;
      case DATE:
        return LocalDate.parse(value);
      default:
        throw new IllegalArgumentException("Unsupported CSV sensor type " + sensor.getSensorType());
    }
  }

  private IllegalArgumentException readFailure(Exception cause) {
    long line = reader == null ? 0 : reader.getLinesRead();
    try {
      close();
    } catch (IOException e) {
      cause.addSuppressed(e);
    }
    return new IllegalArgumentException(
        "Cannot read dataset CSV " + currentFileName + " near line " + line, cause);
  }

  @Override
  public void close() throws IOException {
    if (reader != null) {
      try {
        reader.close();
      } finally {
        reader = null;
        deviceSchema = null;
      }
    }
  }
}
