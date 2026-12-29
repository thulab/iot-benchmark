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

package cn.edu.tsinghua.iot.benchmark.workload;

import cn.edu.tsinghua.iot.benchmark.BenchmarkTestBase;
import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VariantQueryFilterTest extends BenchmarkTestBase {
  @Test(timeout = 30000)
  public void wideSearchStopsAtDeterministicLookupLimit() {
    Config config = new Config();
    config.setDEVICE_NUMBER(100);
    config.setSENSOR_NUMBER(100);
    config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:0:0:0:1");
    config.setVARIANT_DATATYPE_PROPORTION("1:1:1:1:1:1");
    config.initSensorCodes();
    List<Sensor> fields = config.getSENSORS();
    List<Sensor> projection = fields.subList(0, 20);
    List<DeviceSchema> devices = new ArrayList<>();
    for (int id = 0; id < 10; id++) {
      devices.add(new DeviceSchema(id, projection, Map.of()));
    }
    WorkloadException failure =
        assertThrows(
            WorkloadException.class,
            () ->
                VariantQueryFilter.VALUE.select(
                    config,
                    devices,
                    projection,
                    fields,
                    IntStream.range(0, 100).boxed().toList(),
                    new Random(1)));
    assertTrue(failure.getMessage(), failure.getMessage().contains("within 50000000 type lookups"));
  }

  @Test
  public void insufficientNumericFieldsFailBeforeEnumeratingCombinations() {
    Config config = new Config();
    config.setDEVICE_NUMBER(10);
    config.setSENSOR_NUMBER(100);
    config.setINSERT_DATATYPE_PROPORTION("0:0:0:0:0:0:0:0:0:0:0:1");
    config.setVARIANT_DATATYPE_PROPORTION("0:1:0:0:0:0:9");
    config.initSensorCodes();
    List<Sensor> fields = config.getSENSORS();
    List<Sensor> projection = fields.subList(0, 50);
    List<DeviceSchema> devices = List.of(new DeviceSchema(0, projection, Map.of()));
    assertThrows(
        WorkloadException.class,
        () ->
            VariantQueryFilter.NUMERIC.select(
                config,
                devices,
                projection,
                fields,
                IntStream.range(0, 10).boxed().toList(),
                new Random(2)));
  }

  @Test
  public void retriesColumnsThatAreIndividuallyNumericButHaveTooFewSharedDevices()
      throws Exception {
    Config config = new Config();
    config.setIoTDB_DIALECT_MODE(SQLDialect.TREE);
    config.setDEVICE_NUMBER(20);
    config.setSENSOR_NUMBER(4);
    config.setDATA_SEED(741);
    config.setINSERT_DATATYPE_PROPORTION("0:1:0:0:0:0:0:0:0:0:0:3");
    config.setVARIANT_DATATYPE_PROPORTION("1:1:1:1:1:1:1:1:1:1");
    config.initSensorCodes();
    List<Sensor> fields = config.getSENSORS();
    // Each VARIANT field has eight numeric devices. Only s_1 and s_2 share four.
    List<Sensor> projection = List.of(fields.get(3), fields.get(1), fields.get(2));
    List<DeviceSchema> devices = new ArrayList<>();
    for (int id = 0; id < 4; id++) {
      devices.add(new DeviceSchema(id, projection, Map.of()));
    }
    VariantQueryFilter.NUMERIC.select(
        config,
        devices,
        projection,
        fields,
        IntStream.range(0, 20).boxed().toList(),
        new Random(1));
    assertEquals(
        Set.of(3, 5, 7, 13),
        devices.stream().map(DeviceSchema::getDeviceId).collect(Collectors.toSet()));
    for (DeviceSchema device : devices) {
      assertEquals(
          Set.of("s_0", "s_1", "s_2"),
          device.getSensors().stream().map(Sensor::getName).collect(Collectors.toSet()));
    }
  }
}
