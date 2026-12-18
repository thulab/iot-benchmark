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
      assertEquals(expectedType, VariantValueUtils.getValueType(deviceId));
      assertEquals(expectedType, VariantValueUtils.getValueType(deviceId));
      assertEquals(
          expectedClasses[deviceId],
          VariantValueUtils.fromNumber(12.5, expectedType, 0).getClass());
      assertEquals(
          expectedClasses[deviceId],
          VariantValueUtils.fromNumber(-3.25, expectedType, 0).getClass());
    }
  }

  @Test
  public void allVariantColumnsOnOneDeviceUseTheSameType() {
    SensorType deviceType = VariantValueUtils.getValueType(3);
    assertEquals(SensorType.FLOAT, deviceType);
    assertEquals(deviceType, VariantValueUtils.getValueType(3));
  }

  @Test
  public void firstDeviceUsesInt32AndSecondDeviceUsesString() {
    assertEquals(SensorType.INT32, VariantValueUtils.getValueType(0));
    assertEquals(SensorType.STRING, VariantValueUtils.getValueType(1));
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
