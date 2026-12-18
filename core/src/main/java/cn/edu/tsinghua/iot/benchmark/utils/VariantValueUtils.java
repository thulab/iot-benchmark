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

import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;

import java.math.BigDecimal;
import java.math.BigInteger;

/** Helpers for assigning and materializing stable concrete VARIANT types by device and sensor. */
public final class VariantValueUtils {

  // Keep the existing cycle order so sensor zero retains its established device assignments.
  private static final SensorType[] VALUE_TYPES = {
    SensorType.INT32,
    SensorType.STRING,
    SensorType.INT64,
    SensorType.FLOAT,
    SensorType.DOUBLE,
    SensorType.BOOLEAN
  };

  private static volatile ValueTypeDistribution cachedDistribution;

  private VariantValueUtils() {}

  /** Selects the concrete VARIANT value type for a device's sensor zero. */
  public static SensorType getValueType(long deviceId) {
    return getValueType(
        deviceId,
        0,
        ConfigDescriptor.getInstance().getConfig().getVARIANT_VALUE_TYPE_PROPORTION());
  }

  /** Selects the concrete VARIANT value type for sensor zero using explicit proportions. */
  public static SensorType getValueType(long deviceId, String proportions) {
    return getValueType(deviceId, 0, proportions);
  }

  /** Selects the concrete VARIANT value type for a device and sensor. */
  public static SensorType getValueType(long deviceId, int sensorId) {
    return getValueType(
        deviceId,
        sensorId,
        ConfigDescriptor.getInstance().getConfig().getVARIANT_VALUE_TYPE_PROPORTION());
  }

  /** Selects the concrete VARIANT value type using the configured proportions. */
  public static SensorType getValueType(long deviceId, int sensorId, String proportions) {
    return getDistribution(proportions).getValueType(deviceId, sensorId);
  }

  /** Returns whether a concrete VARIANT value type supports numeric query operations. */
  public static boolean isNumericType(SensorType valueType) {
    return valueType == SensorType.INT32
        || valueType == SensorType.INT64
        || valueType == SensorType.FLOAT
        || valueType == SensorType.DOUBLE;
  }

  /** Returns whether a type is supported as a concrete VARIANT value type. */
  public static boolean isSupportedValueType(SensorType valueType) {
    for (SensorType supportedType : VALUE_TYPES) {
      if (supportedType == valueType) {
        return true;
      }
    }
    return false;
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

  private static ValueTypeDistribution getDistribution(String proportions) {
    ValueTypeDistribution distribution = cachedDistribution;
    if (distribution == null || !distribution.proportions.equals(proportions)) {
      synchronized (VariantValueUtils.class) {
        distribution = cachedDistribution;
        if (distribution == null || !distribution.proportions.equals(proportions)) {
          distribution = new ValueTypeDistribution(proportions);
          cachedDistribution = distribution;
        }
      }
    }
    return distribution;
  }

  private static class ValueTypeDistribution {
    private final String proportions;
    private final BigInteger[] cumulativeWeights;
    private final BigInteger totalWeight;
    private final long[] cumulativeWeightsAsLong;
    private final long totalWeightAsLong;

    private ValueTypeDistribution(String proportions) {
      if (proportions == null) {
        throw new IllegalArgumentException("VARIANT value type proportions must not be null");
      }
      this.proportions = proportions;
      String[] values = proportions.split(":", -1);
      if (values.length != SensorType.values().length) {
        throw new IllegalArgumentException(
            "VARIANT_VALUE_TYPE_PROPORTION must contain "
                + SensorType.values().length
                + " values");
      }

      BigDecimal[] parsedWeights = new BigDecimal[values.length];
      int scale = 0;
      for (int i = 0; i < values.length; i++) {
        BigDecimal weight;
        try {
          weight = new BigDecimal(values[i].trim());
        } catch (NumberFormatException e) {
          throw new IllegalArgumentException(
              "Invalid VARIANT value type proportion: " + values[i], e);
        }
        if (weight.signum() < 0) {
          throw new IllegalArgumentException(
              "VARIANT value type proportions must be non-negative");
        }
        SensorType sensorType = SensorType.values()[i];
        if (!isSupportedValueType(sensorType) && weight.signum() != 0) {
          throw new IllegalArgumentException(
              "Unsupported VARIANT value type proportion for " + sensorType);
        }
        parsedWeights[i] = weight;
        if (isSupportedValueType(sensorType)) {
          scale = Math.max(scale, weight.stripTrailingZeros().scale());
        }
      }

      BigInteger[] weights = new BigInteger[VALUE_TYPES.length];
      BigInteger divisor = BigInteger.ZERO;
      for (int i = 0; i < VALUE_TYPES.length; i++) {
        weights[i] =
            parsedWeights[VALUE_TYPES[i].ordinal()].movePointRight(scale).toBigIntegerExact();
        divisor = divisor.gcd(weights[i]);
      }
      if (divisor.signum() == 0) {
        throw new IllegalArgumentException(
            "VARIANT value type proportions must have a positive sum");
      }

      cumulativeWeights = new BigInteger[VALUE_TYPES.length];
      BigInteger cumulative = BigInteger.ZERO;
      for (int i = 0; i < VALUE_TYPES.length; i++) {
        cumulative = cumulative.add(weights[i].divide(divisor));
        cumulativeWeights[i] = cumulative;
      }
      totalWeight = cumulative;

      long totalAsLong;
      long[] cumulativeAsLong = new long[VALUE_TYPES.length];
      try {
        totalAsLong = totalWeight.longValueExact();
        for (int i = 0; i < VALUE_TYPES.length; i++) {
          cumulativeAsLong[i] = cumulativeWeights[i].longValueExact();
        }
      } catch (ArithmeticException e) {
        totalAsLong = -1;
      }
      totalWeightAsLong = totalAsLong;
      cumulativeWeightsAsLong = cumulativeAsLong;
    }

    private SensorType getValueType(long deviceId, int sensorId) {
      BigInteger position = BigInteger.valueOf(deviceId).add(BigInteger.valueOf(sensorId));
      if (totalWeightAsLong > 0) {
        long devicePosition = position.mod(totalWeight).longValue();
        for (int i = 0; i < VALUE_TYPES.length; i++) {
          if (devicePosition < cumulativeWeightsAsLong[i]) {
            return VALUE_TYPES[i];
          }
        }
      } else {
        BigInteger devicePosition = position.mod(totalWeight);
        for (int i = 0; i < VALUE_TYPES.length; i++) {
          if (devicePosition.compareTo(cumulativeWeights[i]) < 0) {
            return VALUE_TYPES[i];
          }
        }
      }
      throw new IllegalStateException("Failed to assign a VARIANT value type");
    }
  }
}
