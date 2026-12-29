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

package cn.edu.tsinghua.iot.benchmark.schema;

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.utils.CommonAlgorithms;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

/**
 * A VARIANT field has one immutable type choice per device. Schema registration and all writers
 * share the same choices, independent of the number and scheduling of clients. Only one byte per
 * device is needed per VARIANT field. Each concrete type shares a sensor and a workload buffer.
 */
public final class VariantColumn {
  private final int firstDevice;
  private final byte[] slots;
  private final List<Sensor> sensors;

  private VariantColumn(String name, Config config, List<SensorType> types) {
    firstDevice = config.getFIRST_DEVICE_INDEX();
    slots = new byte[config.getDEVICE_NUMBER()];
    sensors = types.stream().map(type -> new Sensor(name, type)).toList();
  }

  public int slot(int deviceId) {
    return slots[deviceId - firstDevice];
  }

  public Sensor sensor(int deviceId) {
    return sensors.get(slot(deviceId));
  }

  public List<Sensor> getSensors() {
    return sensors;
  }

  public static Map<String, VariantColumn> create(Config config, double[] weights) {
    List<SensorType> types = new ArrayList<>();
    for (int i = 0; i < weights.length; i++) {
      if (weights[i] > 0) {
        types.add(SensorType.getType(i));
      }
    }
    double[] positiveWeights = Arrays.stream(weights).filter(w -> w > 0).toArray();
    Map<Integer, List<Integer>> groups = groupDevices(config);
    Map<String, VariantColumn> columns = new HashMap<>();
    List<Sensor> sensors = config.getSENSORS();
    for (int column = 0; column < sensors.size(); column++) {
      Sensor sensor = sensors.get(column);
      if (sensor.getSensorType() != SensorType.VARIANT) {
        continue;
      }
      VariantColumn variant = new VariantColumn(sensor.getName(), config, types);
      SplittableRandom random = new SplittableRandom(config.getDATA_SEED() + column);
      for (List<Integer> devices : groups.values()) {
        variant.assign(devices, positiveWeights, random);
      }
      columns.put(sensor.getName(), variant);
    }
    return columns;
  }

  private static Map<Integer, List<Integer>> groupDevices(Config config) {
    Map<Integer, List<Integer>> groups = new LinkedHashMap<>();
    for (int i = 0; i < config.getDEVICE_NUMBER(); i++) {
      int group = 0;
      if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE) {
        try {
          group =
              CommonAlgorithms.mappingId(
                  config.getFIRST_DEVICE_INDEX() + i,
                  config.getDEVICE_NUMBER(),
                  config.getIoTDB_TABLE_NUMBER(),
                  config.getSG_STRATEGY());
        } catch (WorkloadException e) {
          throw new IllegalArgumentException(e.getMessage(), e);
        }
      }
      groups.computeIfAbsent(group, k -> new ArrayList<>()).add(i);
    }
    return groups;
  }

  /** Enumerate whole quotas first, then the largest remainders, before the seeded shuffle. */
  private static void allocate(int devices, double[] weights, Allocation allocation) {
    double total = Arrays.stream(weights).sum();
    double[] remainders = new double[weights.length];
    int assigned = 0;
    for (int slot = 0; slot < weights.length; slot++) {
      double quota = weights[slot] / total * devices;
      int count = (int) quota;
      remainders[slot] = quota - count;
      allocation.accept(slot, assigned, count);
      assigned += count;
    }
    while (assigned < devices) {
      int largest = 0;
      for (int i = 1; i < remainders.length; i++) {
        if (remainders[i] > remainders[largest]) {
          largest = i;
        }
      }
      allocation.accept(largest, assigned++, 1);
      remainders[largest] = -1;
    }
  }

  @FunctionalInterface
  private interface Allocation {
    void accept(int slot, int start, int count);
  }

  /** Counts by concrete SensorType ordinal. No device assignments or sampling are needed. */
  public static int[] deviceCounts(int devices, double[] weights) {
    int[] counts = new int[weights.length];
    allocate(devices, weights, (slot, start, count) -> counts[slot] += count);
    return counts;
  }

  private void assign(List<Integer> devices, double[] weights, SplittableRandom random) {
    allocate(
        devices.size(),
        weights,
        (slot, start, count) -> {
          for (int i = start; i < start + count; i++) {
            slots[devices.get(i)] = (byte) slot;
          }
        });
    // Shuffle the assigned slots, leaving the shared device order unchanged for other columns.
    for (int i = devices.size() - 1; i > 0; i--) {
      int a = devices.get(i);
      int b = devices.get(random.nextInt(i + 1));
      byte tmp = slots[a];
      slots[a] = slots[b];
      slots[b] = tmp;
    }
  }
}
