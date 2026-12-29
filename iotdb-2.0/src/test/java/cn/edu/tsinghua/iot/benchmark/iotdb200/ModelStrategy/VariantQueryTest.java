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

package cn.edu.tsinghua.iot.benchmark.iotdb200.ModelStrategy;

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.workload.GenerateQueryWorkLoad;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.GroupByQuery;
import org.junit.After;
import org.junit.Test;

import java.nio.file.Paths;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantQueryTest {
  static {
    System.setProperty(
        "benchmark-conf",
        Paths.get("..", "configuration", "conf").toAbsolutePath().normalize().toString());
  }

  private final Config config = ConfigDescriptor.getInstance().getConfig();
  private final SQLDialect originalDialect = config.getIoTDB_DIALECT_MODE();
  private final String originalWeights = config.getINSERT_DATATYPE_PROPORTION();
  private final String originalVariants = config.getVARIANT_DATATYPE_PROPORTION();
  private final String originalFunction = config.getQUERY_AGGREGATE_FUN();
  private final int originalSensorCount = config.getSENSOR_NUMBER();
  private final int originalFields = config.getQUERY_SENSOR_NUM();
  private final long originalSeed = config.getQUERY_SEED();
  private final int originalDevices = config.getQUERY_DEVICE_NUM();

  @After
  public void restore() {
    config.setIoTDB_DIALECT_MODE(originalDialect);
    config.setINSERT_DATATYPE_PROPORTION(originalWeights);
    config.setVARIANT_DATATYPE_PROPORTION(originalVariants);
    config.setQUERY_AGGREGATE_FUN(originalFunction);
    config.setSENSOR_NUMBER(originalSensorCount);
    config.setQUERY_SENSOR_NUM(originalFields);
    config.setQUERY_DEVICE_NUM(originalDevices);
    config.setQUERY_SEED(originalSeed);
    config.initSensorCodes();
  }

  private GenerateQueryWorkLoad workload(String weights, String function) {
    config.setIoTDB_DIALECT_MODE(SQLDialect.TABLE);
    config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:0:0:0:1");
    config.setVARIANT_DATATYPE_PROPORTION(weights);
    config.setSENSOR_NUMBER(2);
    config.setQUERY_SENSOR_NUM(2);
    config.setQUERY_DEVICE_NUM(4);
    config.setQUERY_AGGREGATE_FUN(function);
    config.initSensorCodes();
    return new GenerateQueryWorkLoad(0);
  }

  @Test
  public void numericAggregatesExcludeOrdinaryTemporalFieldsWithAndWithoutValueFilters()
      throws Exception {
    config.setSENSOR_NUMBER(6);
    config.setINSERT_DATATYPE_PROPORTION("0:1:1:1:1:0:0:0:1:1");
    config.setQUERY_DEVICE_NUM(2);
    config.initSensorCodes();
    for (SQLDialect dialect : List.of(SQLDialect.TREE, SQLDialect.TABLE)) {
      config.setIoTDB_DIALECT_MODE(dialect);
      GenerateQueryWorkLoad workload = new GenerateQueryWorkLoad(0);
      for (String function : List.of("avg", "SUM")) {
        config.setQUERY_AGGREGATE_FUN(function);
        config.setQUERY_SENSOR_NUM(4);
        for (List<DeviceSchema> devices :
            List.of(
                workload.getAggRangeQuery().getDeviceSchema(),
                workload.getAggValueQuery().getDeviceSchema(),
                workload.getAggRangeValueQuery().getDeviceSchema(),
                workload.getGroupByQuery().getDeviceSchema())) {
          for (DeviceSchema device : devices) {
            assertEquals(
                Set.of(SensorType.INT32, SensorType.INT64, SensorType.FLOAT, SensorType.DOUBLE),
                device.getSensors().stream()
                    .map(Sensor::getSensorType)
                    .collect(Collectors.toSet()));
          }
        }
        config.setQUERY_SENSOR_NUM(6);
        assertEquals(6, workload.getValueRangeQuery().getDeviceSchema().get(0).getSensors().size());
      }
    }
  }

  @Test
  public void valueFilterKeepsDateAndTimestampWhenResamplingVariantDevices() throws Exception {
    config.setSENSOR_NUMBER(3);
    config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:1:1:0:1");
    config.setVARIANT_DATATYPE_PROPORTION("1:1");
    config.setQUERY_SENSOR_NUM(3);
    config.setQUERY_DEVICE_NUM(4);
    config.setQUERY_AGGREGATE_FUN("count");
    for (SQLDialect dialect : List.of(SQLDialect.TREE, SQLDialect.TABLE)) {
      config.setIoTDB_DIALECT_MODE(dialect);
      config.initSensorCodes();
      GenerateQueryWorkLoad workload = new GenerateQueryWorkLoad(0);
      for (List<DeviceSchema> devices :
          List.of(
              workload.getValueRangeQuery().getDeviceSchema(),
              workload.getAggValueQuery().getDeviceSchema(),
              workload.getAggRangeValueQuery().getDeviceSchema())) {
        assertEquals(4, devices.size());
        for (DeviceSchema device : devices) {
          assertEquals(
              Set.of(SensorType.TIMESTAMP, SensorType.DATE, SensorType.INT32),
              device.getValueSensors().stream()
                  .map(Sensor::getSensorType)
                  .collect(Collectors.toSet()));
        }
      }
    }
  }

  @Test
  public void ordinaryProjectionDoesNotInspectUnselectedVariants() throws Exception {
    config.setIoTDB_DIALECT_MODE(SQLDialect.TABLE);
    config.setSENSOR_NUMBER(2);
    config.setINSERT_DATATYPE_PROPORTION("0:1:0:0:0:0:0:0:0:0:0:1");
    config.setQUERY_AGGREGATE_FUN("avg");
    config.setQUERY_SENSOR_NUM(1);
    config.setQUERY_DEVICE_NUM(1);
    config.setQUERY_SEED(4096); // First nextInt(2) selects s_0.
    config.initSensorCodes();
    List<Sensor> fields = config.getSENSORS();
    fields.set(
        1,
        new Sensor("s_1", SensorType.VARIANT) {
          @Override
          public SensorType getSensorType() {
            throw new AssertionError("Inspected an unselected VARIANT field");
          }
        });
    config.setSENSORS(fields);
    AggRangeQuery query = new GenerateQueryWorkLoad(0).getAggRangeQuery();
    assertEquals(List.of(fields.get(0)), query.getDeviceSchema().get(0).getSensors());
  }

  @Test
  public void incompatibleVariantFallsBackToOrdinaryFieldOnOriginalDevices() throws Exception {
    config.setQUERY_SEED(0); // First nextInt(2) selects s_1.
    GenerateQueryWorkLoad generator = workload("0:0:0:0:0:0:1", "sum");
    config.setINSERT_DATATYPE_PROPORTION("0:1:0:0:0:0:0:0:0:0:0:1");
    config.setQUERY_SENSOR_NUM(1);
    config.initSensorCodes();
    List<DeviceSchema> original = new GenerateQueryWorkLoad(0).getRangeQuery().getDeviceSchema();
    assertEquals(SensorType.VARIANT, original.get(0).getSensors().get(0).getSensorType());
    List<DeviceSchema> filtered = generator.getAggRangeQuery().getDeviceSchema();
    assertEquals(
        original.stream().map(DeviceSchema::getDeviceId).toList(),
        filtered.stream().map(DeviceSchema::getDeviceId).toList());
    assertEquals(SensorType.INT32, filtered.get(0).getSensors().get(0).getSensorType());
  }

  @Test
  public void everyDeviceMustSupportTheCommonProjection() throws Exception {
    GenerateQueryWorkLoad workload = workload("0:2:0:0:2:0:6", "avg");
    TableStrategy table = new TableStrategy(config.getDbConfig());
    for (int i = 0; i < 12; i++) {
      AggRangeQuery avg = workload.getAggRangeQuery();
      assertNumeric(avg.getDeviceSchema());
      String sql = table.getAggQuerySqlHead(avg.getDeviceSchema(), avg.getAggFun());
      assertTrue(sql.contains("avg(s_0)") && sql.contains("avg(s_1)"));
      GroupByQuery group = workload.getGroupByQuery();
      assertNumeric(group.getDeviceSchema());
      assertTrue(table.getGroupByQuerySQL(group, true).contains("avg(s_1)"));
      assertNumeric(workload.getAggRangeValueQuery().getDeviceSchema());
      assertNumeric(workload.getAggValueQuery().getDeviceSchema());
      List<DeviceSchema> devices = workload.getValueRangeQuery().getDeviceSchema();
      assertNumeric(devices);
      String predicate = table.getValueFilterClause(devices, 5);
      assertTrue(predicate.contains("s_1 > 5"));
      assertFalse(predicate.contains("CAST"));
    }
  }

  private void assertNumeric(List<DeviceSchema> devices) {
    assertEquals(4, devices.size());
    assertEquals(4, devices.stream().map(DeviceSchema::getDeviceId).distinct().count());
    for (DeviceSchema device : devices) {
      assertEquals(devices.get(0).getTable(), device.getTable());
      assertEquals(devices.get(0).getSensors(), device.getSensors());
      assertEquals(2, device.getSensors().size());
      for (Sensor field : device.getSensors()) {
        assertEquals(SensorType.VARIANT, field.getSensorType());
      }
      for (Sensor field : device.getValueSensors()) {
        assertTrue(Set.of(SensorType.INT32, SensorType.DOUBLE).contains(field.getSensorType()));
      }
    }
  }

  @Test
  public void stringVariantsAllowRawReadsCountAndLatestButNotNumericPredicates() throws Exception {
    GenerateQueryWorkLoad workload = workload("0:0:0:0:0:0:1", "count");
    TableStrategy table = new TableStrategy(config.getDbConfig());
    assertEquals(4, workload.getPreciseQuery().getDeviceSchema().size());
    assertEquals(4, workload.getRangeQuery().getDeviceSchema().size());
    assertTrue(
        table
            .getLatestPointQuerySql(workload.getLatestPointQuery().getDeviceSchema())
            .contains("last_by(s_0, time)"));
    assertTrue(table.getGroupByQuerySQL(workload.getGroupByQuery(), false).contains("count(s_1)"));
    assertEquals("count", workload.getAggRangeQuery().getAggFun());
    assertThrows(WorkloadException.class, workload::getValueRangeQuery);
    assertThrows(WorkloadException.class, workload::getAggValueQuery);
    assertThrows(WorkloadException.class, workload::getAggRangeValueQuery);
    config.setQUERY_AGGREGATE_FUN("sum");
    assertThrows(WorkloadException.class, workload::getAggRangeQuery);
    assertThrows(WorkloadException.class, workload::getGroupByQuery);
  }

  @Test
  public void minMaxRequireACommonOrderableTypePerField() throws Exception {
    GenerateQueryWorkLoad workload = workload("0:1:0:0:1:0:6", "max");
    for (String function : List.of("min", "max")) {
      config.setQUERY_AGGREGATE_FUN(function);
      List<DeviceSchema> devices = workload.getAggRangeQuery().getDeviceSchema();
      for (int i = 0; i < 2; i++) {
        boolean string =
            devices.get(0).getValueSensors().get(i).getSensorType() == SensorType.STRING;
        for (DeviceSchema device : devices) {
          assertEquals(
              string, device.getValueSensors().get(i).getSensorType() == SensorType.STRING);
        }
      }
    }
    GenerateQueryWorkLoad objects = workload("0:0:0:0:0:0:0:0:0:0:1", "min");
    assertThrows(WorkloadException.class, objects::getAggRangeQuery);
  }
}
