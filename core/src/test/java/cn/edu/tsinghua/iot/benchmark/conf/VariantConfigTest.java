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

package cn.edu.tsinghua.iot.benchmark.conf;

import cn.edu.tsinghua.iot.benchmark.BenchmarkTestBase;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.schema.VariantColumn;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBSwitch;
import cn.edu.tsinghua.iot.benchmark.utils.CommonAlgorithms;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class VariantConfigTest extends BenchmarkTestBase {
  private static final String MIXED = "0:1:0:0:0:0:0:0:0:0:0:1";

  private Config config(SQLDialect dialect) {
    Config config = new Config();
    config.setIoTDB_DIALECT_MODE(dialect);
    config.setDB_SWITCH(DBSwitch.DB_IOT_200_SESSION_BY_TABLET);
    config.setSENSOR_NUMBER(4);
    config.setDEVICE_NUMBER(20);
    config.setINSERT_DATATYPE_PROPORTION(MIXED);
    config.setVARIANT_DATATYPE_PROPORTION("0:7:0:0:2:0:1");
    return config;
  }

  @Test
  public void validateQueryDimensionsForRawAndFilteredReadsOnlyWhenEnabled() {
    Config config = config(SQLDialect.TREE);
    config.setQUERY_DEVICE_NUM(30);
    config.setQUERY_SENSOR_NUM(6);
    config.setOPERATION_PROPORTION("1");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));

    for (String ops : List.of("1:0:1", "0:0:0:1", "0:0:0:0:1")) {
      config.setOPERATION_PROPORTION(ops);
      config.setINSERT_DATATYPE_PROPORTION("0:1");
      config.setQUERY_SENSOR_NUM(4);
      for (int invalid : new int[] {-1, 0, 30}) {
        config.setQUERY_DEVICE_NUM(invalid);
        assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
      }
      config.setQUERY_DEVICE_NUM(20);
      for (int invalid : new int[] {-1, 0, 6}) {
        config.setQUERY_SENSOR_NUM(invalid);
        assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
      }
      config.setQUERY_SENSOR_NUM(4);
      assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    }
  }

  @Test
  public void nonCountAggregatesFilterOrdinaryFieldsButAcceptAnyVariantType() {
    for (SQLDialect dialect : List.of(SQLDialect.TREE, SQLDialect.TABLE)) {
      Config config = config(dialect);
      config.setQUERY_DEVICE_NUM(20);
      config.setQUERY_SENSOR_NUM(2);
      config.setVARIANT_DATATYPE_PROPORTION("1:0:0:0:0:1");
      for (String ops : List.of("1:0:0:0:1", "0:0:0:0:0:0:0:1", "0:0:0:0:0:0:0:0:0:0:0:1")) {
        config.setOPERATION_PROPORTION(ops);
        for (String function :
            List.of(
                "first",
                "last",
                "first_value",
                "last_value",
                "first_by",
                "last_by",
                "min_time",
                "max_time",
                "time_duration",
                "mode")) {
          config.setQUERY_AGGREGATE_FUN(function);
          config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:1");
          assertFalse(function, ConfigDescriptor.checkWorkloadSizes(config));
          // One usable INT32 and one VARIANT suffice, even across different concrete types.
          config.setINSERT_DATATYPE_PROPORTION("1:1:0:0:0:0:1:0:0:0:0:1");
          assertTrue(function, ConfigDescriptor.checkWorkloadSizes(config));
          config.setQUERY_SENSOR_NUM(3);
          assertFalse(function, ConfigDescriptor.checkWorkloadSizes(config));
          config.setQUERY_SENSOR_NUM(2);
        }
        config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:1");
        config.setQUERY_AGGREGATE_FUN("count");
        assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
      }
      config.setQUERY_AGGREGATE_FUN("last_value");
      config.setOPERATION_PROPORTION("0:1:1:0:0:0:0:0:1:1");
      assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
      config.setQUERY_AGGREGATE_FUN("approx_count_distinct");
      config.setOPERATION_PROPORTION("0:0:0:0:0:0:0:1");
      assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    }
  }

  @Test
  public void validateOnlyEnabledOperationsAndCombineNumericQuotas() {
    Config config = config(SQLDialect.TREE);
    config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:0:0:0:1");
    config.setVARIANT_DATATYPE_PROPORTION("0:1:0:0:0:0:9");
    config.setQUERY_DEVICE_NUM(3);
    config.setOPERATION_PROPORTION("0:0:0:1");
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_DEVICE_NUM(2);
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));

    // One INT32 and one DOUBLE device make one compatible numeric group.
    config.setVARIANT_DATATYPE_PROPORTION("0:1:0:0:1:0:18");
    config.setQUERY_AGGREGATE_FUN("avg");
    config.setOPERATION_PROPORTION("0:0:0:0:1");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_DEVICE_NUM(3);
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_AGGREGATE_FUN("min_value");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setOPERATION_PROPORTION("0:0:0:0:1:0:1");
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setOPERATION_PROPORTION("0:1:1:0:1:0:0:1:1");
    config.setQUERY_AGGREGATE_FUN("count");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setOPERATION_PROPORTION("1");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
  }

  @Test
  public void countActualOrdinaryColumnsAndUsePerTableRounding() {
    Config config = config(SQLDialect.TABLE);
    config.setIoTDB_TABLE_NUMBER(4);
    config.setOPERATION_PROPORTION("0:0:0:0:0:0:0:0:0:0:1");
    config.setVARIANT_DATATYPE_PROPORTION("0:3:0:0:0:0:7");
    config.setQUERY_SENSOR_NUM(3);
    // Two INT32 columns plus two VARIANT fields with two numeric devices per five-device table.
    config.setQUERY_DEVICE_NUM(2);
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_DEVICE_NUM(3);
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_SENSOR_NUM(2);
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_SENSOR_NUM(3);
    config.setQUERY_AGGREGATE_FUN("max");
    config.setOPERATION_PROPORTION("0:0:0:0:0:0:0:0:0:0:0:1");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_DEVICE_NUM(4);
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
  }

  @Test
  public void hashAssignmentUsesActualTableSizesForWritesAndQueries() throws Exception {
    Config config = config(SQLDialect.TABLE);
    config.setIoTDB_TABLE_NUMBER(4);
    config.setDATA_CLIENT_NUMBER(1);
    config.setDEVICE_NUM_PER_WRITE(5);
    config.setSG_STRATEGY("hash");
    assertEquals(Map.of(0, 6, 1, 5, 2, 4, 3, 5), CommonAlgorithms.devicesPerTable(config));
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setSG_STRATEGY("mod");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setSG_STRATEGY("div");
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));

    config.setDEVICE_NUM_PER_WRITE(1);
    config.setSG_STRATEGY("hash");
    config.setOPERATION_PROPORTION("0:0:0:1");
    config.setQUERY_SENSOR_NUM(3);
    config.setVARIANT_DATATYPE_PROPORTION("0:45:0:0:0:0:55");
    // Only the six-device table gets three numeric devices.
    config.setQUERY_DEVICE_NUM(3);
    assertTrue(ConfigDescriptor.checkWorkloadSizes(config));
    config.setQUERY_DEVICE_NUM(4);
    assertFalse(ConfigDescriptor.checkWorkloadSizes(config));
    config.setFIRST_DEVICE_INDEX(20);
    Map<Integer, Integer> actual = new HashMap<>();
    for (int id = 20; id < 40; id++) {
      actual.merge(CommonAlgorithms.mappingId(id, 20, 4, "hash"), 1, Integer::sum);
    }
    assertEquals(actual, CommonAlgorithms.devicesPerTable(config));
  }

  @Test
  public void oldWeightsAndOrdinalsStillWork() {
    Config config = config(SQLDialect.TREE);
    config.setINSERT_DATATYPE_PROPORTION("0:1:0:0:0:0:0:0:0:0:1");
    config.initSensorCodes();
    assertFalse(config.hasVariant());
    assertEquals(
        List.of(SensorType.INT32, SensorType.INT32, SensorType.OBJECT, SensorType.OBJECT),
        config.getSENSORS().stream().map(Sensor::getSensorType).toList());
    assertEquals(SensorType.OBJECT, SensorType.getType(10));
    assertEquals(SensorType.VARIANT, SensorType.getType(11));
  }

  @Test
  public void eachTableAndColumnGetsItsOwnQuota() throws Exception {
    Config config = config(SQLDialect.TABLE);
    config.setIoTDB_TABLE_NUMBER(2);
    config.setFIRST_DEVICE_INDEX(20);
    for (String strategy : List.of("mod", "div", "hash")) {
      config.setSG_STRATEGY(strategy);
      config.initSensorCodes();
      assertEquals(
          List.of(SensorType.INT32, SensorType.INT32, SensorType.VARIANT, SensorType.VARIANT),
          config.getSENSORS().stream().map(Sensor::getSensorType).toList());
      for (String name : List.of("s_2", "s_3")) {
        VariantColumn column = config.getVariantColumn(name);
        Map<Integer, Map<SensorType, Integer>> counts = new HashMap<>();
        for (int id = 20; id < 40; id++) {
          int table = CommonAlgorithms.mappingId(id, 20, 2, strategy);
          counts
              .computeIfAbsent(table, k -> new HashMap<>())
              .merge(column.sensor(id).getSensorType(), 1, Integer::sum);
        }
        assertEquals(2, counts.size());
        for (Map<SensorType, Integer> count : counts.values()) {
          assertEquals(
              Map.of(SensorType.INT32, 7, SensorType.DOUBLE, 2, SensorType.STRING, 1), count);
        }
      }
    }
  }

  @Test
  public void treeUsesLargestRemaindersAndStableIndependentAssignments() {
    Config config = config(SQLDialect.TREE);
    config.setDEVICE_NUMBER(17);
    config.setIoTDB_TABLE_NUMBER(3);
    config.initSensorCodes();
    List<SensorType> first = assignments(config, "s_2");
    assertEquals(12, first.stream().filter(t -> t == SensorType.INT32).count());
    assertEquals(3, first.stream().filter(t -> t == SensorType.DOUBLE).count());
    assertEquals(2, first.stream().filter(t -> t == SensorType.STRING).count());
    assertNotEquals(first, assignments(config, "s_3"));
    config.setDATA_CLIENT_NUMBER(3);
    config.initSensorCodes();
    assertEquals(first, assignments(config, "s_2"));
    config.setDATA_SEED(config.getDATA_SEED() + 1);
    config.initSensorCodes();
    assertNotEquals(first, assignments(config, "s_2"));
  }

  private List<SensorType> assignments(Config config, String name) {
    List<SensorType> result = new ArrayList<>();
    for (int i = 0; i < config.getDEVICE_NUMBER(); i++) {
      result.add(config.getVariantColumn(name).sensor(i).getSensorType());
    }
    return result;
  }

  @Test
  public void rejectsInvalidWeightsAndNestedVariant() {
    Config config = config(SQLDialect.TABLE);
    for (String invalid : List.of("0:0", "-1:2", "0::1", "1:NaN", "Infinity", "bad", MIXED)) {
      config.setVARIANT_DATATYPE_PROPORTION(invalid);
      assertFalse(invalid, ConfigDescriptor.checkInsertDataTypeProportion(config));
    }
    config.setVARIANT_DATATYPE_PROPORTION("0:1:0");
    assertTrue(ConfigDescriptor.checkInsertDataTypeProportion(config));
    config.setINSERT_DATATYPE_PROPORTION(MIXED + ":1");
    assertFalse(ConfigDescriptor.checkInsertDataTypeProportion(config));
  }

  @Test
  public void onlySupportedSessionModesPassValidation() {
    Config config = config(SQLDialect.TREE);
    for (DBSwitch mode :
        List.of(DBSwitch.DB_IOT_200_SESSION_BY_RECORD, DBSwitch.DB_IOT_200_SESSION_BY_RECORDS)) {
      config.setDB_SWITCH(mode);
      config.setIoTDB_DIALECT_MODE(SQLDialect.TREE);
      assertTrue(ConfigDescriptor.checkInsertDataTypeProportion(config));
      config.setIoTDB_DIALECT_MODE(SQLDialect.TABLE);
      assertFalse(ConfigDescriptor.checkInsertDataTypeProportion(config));
    }
    config.setDB_SWITCH(DBSwitch.DB_IOT_200_SESSION_BY_TABLET);
    config.setVARIANT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:0:0:1");
    assertTrue(ConfigDescriptor.checkInsertDataTypeProportion(config));
    config.setIoTDB_DIALECT_MODE(SQLDialect.TREE);
    assertFalse(ConfigDescriptor.checkInsertDataTypeProportion(config));
    config.setVARIANT_DATATYPE_PROPORTION("0:1:0");
    config.setTEMPLATE(true);
    assertFalse(ConfigDescriptor.checkInsertDataTypeProportion(config));
    config.setTEMPLATE(false);
    assertTrue(ConfigDescriptor.checkInsertDataTypeProportion(config));
    for (DBSwitch mode :
        List.of(
            DBSwitch.DB_IOT_130_SESSION_BY_TABLET,
            DBSwitch.DB_IOT_200_REST,
            DBSwitch.DB_IOT_200_JDBC)) {
      config.setDB_SWITCH(mode);
      assertFalse(ConfigDescriptor.checkInsertDataTypeProportion(config));
    }
  }
}
