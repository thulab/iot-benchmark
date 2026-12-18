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

package cn.edu.tsinghua.iot.benchmark.utils;

import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class VariantValueUtilsTest {

  private static final String DEFAULT_PROPORTIONS = "1:1:1:1:1:0:1:0:0:0:0:0";

  @Test
  public void valueTypeIsStableForDeviceAndVariesAcrossDevices() {
    SensorType[] expectedTypes = {
      SensorType.INT32,
      SensorType.STRING,
      SensorType.INT64,
      SensorType.FLOAT,
      SensorType.DOUBLE,
      SensorType.BOOLEAN
    };
    Class<?>[] expectedClasses = {
      Integer.class,
      String.class,
      Long.class,
      Float.class,
      Double.class,
      Boolean.class
    };

    for (int deviceId = 0; deviceId < expectedTypes.length; deviceId++) {
      SensorType expectedType = expectedTypes[deviceId];
      assertEquals(expectedType, VariantValueUtils.getValueType(deviceId, DEFAULT_PROPORTIONS));
      assertEquals(expectedType, VariantValueUtils.getValueType(deviceId, DEFAULT_PROPORTIONS));
      assertEquals(
          expectedClasses[deviceId],
          VariantValueUtils.fromNumber(12.5, expectedType, 0).getClass());
      assertEquals(
          expectedClasses[deviceId],
          VariantValueUtils.fromNumber(-3.25, expectedType, 0).getClass());
    }
  }

  @Test
  public void sameVariantCellUsesAStableTypeForADevice() {
    SensorType deviceType = VariantValueUtils.getValueType(3, DEFAULT_PROPORTIONS);
    assertEquals(SensorType.FLOAT, deviceType);
    assertEquals(deviceType, VariantValueUtils.getValueType(3, DEFAULT_PROPORTIONS));
  }

  @Test
  public void firstDeviceUsesInt32AndSecondDeviceUsesString() {
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0, DEFAULT_PROPORTIONS));
    assertEquals(SensorType.STRING, VariantValueUtils.getValueType(1, DEFAULT_PROPORTIONS));
  }

  @Test
  public void assignsConcreteTypesUsingConfiguredWeightsInSensorTypeOrder() {
    String proportions = "0:2:1:0:0:0:0:0:0:0:0:0";

    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0, 0, proportions));
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(1, 0, proportions));
    assertEquals(SensorType.INT64, VariantValueUtils.getValueType(2, 0, proportions));
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(3, 0, proportions));
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0, 1, proportions));
    assertEquals(SensorType.INT64, VariantValueUtils.getValueType(1, 1, proportions));
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(2, 1, proportions));
  }

  @Test
  public void assignsAllDevicesStringWhenOnlyStringHasWeight() {
    String proportions = "0:0:0:0:0:0:1:0:0:0:0:0";

    assertEquals(SensorType.STRING, VariantValueUtils.getValueType(0, 0, proportions));
    assertEquals(SensorType.STRING, VariantValueUtils.getValueType(18, 5, proportions));
  }

  @Test
  public void differentVariantSensorsOnOneDeviceCanUseDifferentTypes() {
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0, 0, DEFAULT_PROPORTIONS));
    assertEquals(SensorType.STRING, VariantValueUtils.getValueType(0, 1, DEFAULT_PROPORTIONS));
    assertEquals(SensorType.INT64, VariantValueUtils.getValueType(0, 2, DEFAULT_PROPORTIONS));
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0, 6, DEFAULT_PROPORTIONS));
  }

  @Test
  public void eachVariantSensorUsesTheConfiguredDistributionAcrossDevices() {
    String proportions = "1:2:1:0:0:0:0:0:0:0:0:0";
    SensorType[] types = {SensorType.BOOLEAN, SensorType.INT32, SensorType.INT64};
    int[] expectedCounts = {1, 2, 1};

    for (int sensorId = 0; sensorId < 4; sensorId++) {
      int[] actualCounts = new int[types.length];
      for (int deviceId = 0; deviceId < 4; deviceId++) {
        SensorType valueType = VariantValueUtils.getValueType(deviceId, sensorId, proportions);
        for (int typeIndex = 0; typeIndex < types.length; typeIndex++) {
          if (valueType == types[typeIndex]) {
            actualCounts[typeIndex]++;
          }
        }
      }
      assertEquals(expectedCounts[0], actualCounts[0]);
      assertEquals(expectedCounts[1], actualCounts[1]);
      assertEquals(expectedCounts[2], actualCounts[2]);
    }
  }

  @Test
  public void identifiesNumericTypesAllowedForVariantValueQueries() {
    assertTrue(VariantValueUtils.isNumericType(SensorType.INT32));
    assertTrue(VariantValueUtils.isNumericType(SensorType.INT64));
    assertTrue(VariantValueUtils.isNumericType(SensorType.FLOAT));
    assertTrue(VariantValueUtils.isNumericType(SensorType.DOUBLE));
    assertFalse(VariantValueUtils.isNumericType(SensorType.STRING));
    assertFalse(VariantValueUtils.isNumericType(SensorType.BOOLEAN));
  }

  @Test
  public void parsesAndMultipliesVariantValuesWithoutChangingTheirType() {
    Object value = VariantValueUtils.parse("12.5", SensorType.DOUBLE);
    Object multiplied = VariantValueUtils.multiply(value, SensorType.DOUBLE, 2);

    assertEquals(Double.valueOf(25.0), multiplied);
    assertEquals(Double.class, multiplied.getClass());
  }
}
