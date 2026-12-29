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

package cn.edu.tsinghua.iot.benchmark.iotdb200.DMLStrategy;

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.MultiDeviceBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.iotdb200.IoTDB;
import cn.edu.tsinghua.iot.benchmark.iotdb200.ModelStrategy.TableStrategy;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import org.apache.tsfile.enums.ColumnCategory;
import org.apache.tsfile.enums.TSDataType;
import org.apache.tsfile.utils.VariantArray;
import org.apache.tsfile.write.record.Tablet;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Paths;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class VariantTabletTest {
  static {
    System.setProperty(
        "benchmark-conf",
        Paths.get("..", "configuration", "conf").toAbsolutePath().normalize().toString());
  }

  private final Config config = ConfigDescriptor.getInstance().getConfig();
  private final String originalWeights = config.getINSERT_DATATYPE_PROPORTION();
  private final String originalVariants = config.getVARIANT_DATATYPE_PROPORTION();
  private final SQLDialect originalDialect = config.getIoTDB_DIALECT_MODE();
  private final int originalSensors = config.getSENSOR_NUMBER();
  private final int originalDevices = config.getDEVICE_NUMBER();
  private final int originalBatchSize = config.getDEVICE_NUM_PER_WRITE();

  @Before
  public void setUp() {
    config.setSENSOR_NUMBER(2);
    config.setINSERT_DATATYPE_PROPORTION("0:1:0:0:0:0:0:0:0:0:0:1");
  }

  @After
  public void restore() {
    config.setINSERT_DATATYPE_PROPORTION(originalWeights);
    config.setVARIANT_DATATYPE_PROPORTION(originalVariants);
    config.setIoTDB_DIALECT_MODE(originalDialect);
    config.setSENSOR_NUMBER(originalSensors);
    config.setDEVICE_NUMBER(originalDevices);
    config.setDEVICE_NUM_PER_WRITE(originalBatchSize);
    config.initSensorCodes();
  }

  private MultiDeviceBatch batch(SQLDialect dialect, int devices, String weights) {
    config.setIoTDB_DIALECT_MODE(dialect);
    config.setDEVICE_NUMBER(devices);
    config.setDEVICE_NUM_PER_WRITE(devices);
    config.setVARIANT_DATATYPE_PROPORTION(weights);
    config.initSensorCodes();
    MultiDeviceBatch batch = new MultiDeviceBatch(devices);
    for (int id = 0; id < devices; id++) {
      DeviceSchema schema = new DeviceSchema(id, config.getSENSORS(), Map.of("site", "north"));
      SensorType type = config.getVariantColumn("s_1").sensor(id).getSensorType();
      Object value =
          switch (type) {
            case BOOLEAN -> true;
            case INT32 -> 42;
            case INT64, TIMESTAMP -> 123L;
            case FLOAT -> 1.25f;
            case DOUBLE -> 2.5d;
            case DATE -> LocalDate.of(2026, 12, 25);
            case STRING, TEXT, BLOB -> "same bytes";
            case OBJECT -> new byte[] {1, 2, 3};
            default -> throw new AssertionError(type);
          };
      batch.addSchemaAndContent(
          schema,
          List.of(
              new Record(1, new ArrayList<>(Arrays.asList(id, value))),
              new Record(2, new ArrayList<>(Arrays.asList(id, null))),
              new Record(3, new ArrayList<>(Arrays.asList(id, value)))));
    }
    return batch;
  }

  @Test
  public void tableRetainsVariantAndEveryConcreteTypeAcrossSerialization() throws Exception {
    MultiDeviceBatch batch = batch(SQLDialect.TABLE, 11, "1:1:1:1:1:1:1:1:1:1:1");
    assertEquals(
        "create table if not exists table_0(s_0 INT32 FIELD, s_1 VARIANT FIELD, device_id STRING TAG, site STRING TAG)",
        TableStrategy.createTableSql(batch.getDeviceSchema()));
    IoTDB iotdb = new IoTDB(config.getDbConfig(), false) {};
    Tablet original = SessionStrategy.genTablet(iotdb, batch);
    Tablet tablet = Tablet.deserialize(original.serialize());
    assertEquals(original, tablet);
    assertEquals(33, tablet.getRowSize());
    assertEquals(TSDataType.VARIANT, tablet.getSchemas().get(1).getType());
    assertEquals(
        List.of(ColumnCategory.FIELD, ColumnCategory.FIELD, ColumnCategory.TAG, ColumnCategory.TAG),
        tablet.getColumnTypes());
    VariantArray values = (VariantArray) tablet.getValues()[1];
    EnumSet<TSDataType> types = EnumSet.noneOf(TSDataType.class);
    for (int id = 0; id < 11; id++) {
      TSDataType expected =
          TSDataType.valueOf(config.getVariantColumn("s_1").sensor(id).getSensorType().name());
      int row = id * 3;
      assertEquals(id, tablet.getValue(row, 0));
      assertEquals("d_" + id, tablet.getValue(row, 2).toString());
      assertEquals("north", tablet.getValue(row, 3).toString());
      assertEquals(expected, values.getValueType(row));
      assertTrue(tablet.isNull(row + 1, 1));
      assertNull(values.getValueType(row + 1));
      assertEquals(expected, values.getValueType(row + 2));
      types.add(expected);
    }
    assertEquals(11, types.size());
  }

  @Test
  public void treeTabletsUseOneConcreteSchemaPerDevice() throws Exception {
    MultiDeviceBatch batch = batch(SQLDialect.TREE, 2, "0:1:0:0:1");
    IoTDB iotdb = new IoTDB(config.getDbConfig(), false) {};
    Map<String, Tablet> tablets = SessionStrategy.genTreeTablets(iotdb, batch);
    assertEquals(2, tablets.size());
    EnumSet<TSDataType> types = EnumSet.noneOf(TSDataType.class);
    for (Tablet tablet : tablets.values()) {
      assertEquals(3, tablet.getRowSize());
      int id = (int) tablet.getValue(0, 0);
      TSDataType type = tablet.getSchemas().get(1).getType();
      assertEquals(config.getVariantColumn("s_1").sensor(id).getSensorType().name(), type.name());
      assertTrue(tablet.isNull(1, 1));
      types.add(type);
    }
    assertEquals(EnumSet.of(TSDataType.INT32, TSDataType.DOUBLE), types);
  }
}
