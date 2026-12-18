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

/** Helpers for assigning and materializing a stable concrete VARIANT type for each device. */
public final class VariantValueUtils {

  private static final SensorType[] VALUE_TYPES = {
    SensorType.INT32,
    SensorType.STRING,
    SensorType.INT64,
    SensorType.FLOAT,
    SensorType.DOUBLE,
    SensorType.BOOLEAN
  };

  private VariantValueUtils() {}

  /** Selects one concrete VARIANT value type for a device. */
  public static SensorType getValueType(long deviceId) {
    int typeIndex = (int) Math.floorMod(deviceId, VALUE_TYPES.length);
    return VALUE_TYPES[typeIndex];
  }

  /** Returns whether a concrete VARIANT value type supports numeric query operations. */
  public static boolean isNumericType(SensorType valueType) {
    return valueType == SensorType.INT32
        || valueType == SensorType.INT64
        || valueType == SensorType.FLOAT
        || valueType == SensorType.DOUBLE;
  }

  /** Converts a generated numeric value to the concrete type assigned to a VARIANT cell. */
  public static Object fromNumber(double value, SensorType valueType, double booleanThreshold) {
    switch (valueType) {
      case BOOLEAN:
        return value > booleanThreshold;
      case INT32:
        return (int) value;
      case INT64:
        return (long) value;
      case FLOAT:
        return (float) value;
      case DOUBLE:
        return value;
      case STRING:
        return String.valueOf(value);
      default:
        throw new IllegalArgumentException("Unsupported VARIANT value type: " + valueType);
    }
  }

  /** Parses a VARIANT value read from a generated CSV data set. */
  public static Object parse(String value, SensorType valueType) {
    switch (valueType) {
      case BOOLEAN:
        return Boolean.parseBoolean(value);
      case INT32:
        return Integer.parseInt(value);
      case INT64:
        return Long.parseLong(value);
      case FLOAT:
        return Float.parseFloat(value);
      case DOUBLE:
        return Double.parseDouble(value);
      case STRING:
        return value;
      default:
        throw new IllegalArgumentException("Unsupported VARIANT value type: " + valueType);
    }
  }

  /** Scales numeric VARIANT values while preserving their assigned Java type. */
  public static Object multiply(Object value, SensorType valueType, int multiplier) {
    switch (valueType) {
      case INT32:
        return ((Integer) value) * multiplier;
      case INT64:
        return ((Long) value) * multiplier;
      case FLOAT:
        return ((Float) value) * multiplier;
      case DOUBLE:
        return ((Double) value) * multiplier;
      case BOOLEAN:
      case STRING:
        return value;
      default:
        throw new IllegalArgumentException("Unsupported VARIANT value type: " + valueType);
    }
  }
}
