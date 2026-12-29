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

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.schema.MetaUtil;
import cn.edu.tsinghua.iot.benchmark.schema.VariantColumn;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/** Type requirements applied only to sampled VARIANT fields in generated IoTDB queries. */
enum VariantQueryFilter {
  ANY,
  NUMERIC,
  ORDERABLE;

  static VariantQueryFilter forAggregate(String function) {
    return switch (function.toLowerCase(Locale.ROOT)) {
      case "count",
              "first",
              "last",
              "first_value",
              "last_value",
              "first_by",
              "last_by",
              "min_time",
              "max_time",
              "time_duration",
              "mode" ->
          ANY;
      case "min", "max", "min_value", "max_value" -> ORDERABLE;
      default -> NUMERIC;
    };
  }

  // All numeric types have a common numeric type. Other types must match exactly.
  // The tree MIN_VALUE/MAX_VALUE functions support fewer types than table MIN/MAX.
  private SensorType family(SensorType type, SQLDialect dialect) {
    return switch (type) {
      case INT32, INT64, FLOAT, DOUBLE -> SensorType.DOUBLE;
      case DATE, TIMESTAMP, STRING -> this == ORDERABLE ? type : null;
      case BOOLEAN, TEXT, BLOB -> this == ORDERABLE && dialect == SQLDialect.TABLE ? type : null;
      default -> null;
    };
  }

  private boolean compatible(Config config, Sensor field, List<DeviceSchema> devices) {
    if (field.getSensorType() != SensorType.VARIANT) {
      return !GenerateQueryWorkLoad.excludedFromFilteredQuery(field.getSensorType())
          && family(field.getSensorType(), config.getIoTDB_DIALECT_MODE()) != null;
    }
    VariantColumn column = config.getVariantColumn(field.getName());
    SensorType common = null;
    for (DeviceSchema device : devices) {
      SensorType actual = column.sensor(device.getDeviceId()).getSensorType();
      SensorType next = family(actual, config.getIoTDB_DIALECT_MODE());
      if (next == null || (common != null && next != common)) {
        return false;
      }
      common = next;
    }
    return true;
  }

  void select(
      Config config,
      List<DeviceSchema> devices,
      List<Sensor> projection,
      List<Sensor> fields,
      List<Integer> pool,
      Random random)
      throws WorkloadException {
    if (this == ANY) {
      return;
    }
    // A successful first draw requires neither a scan of the other fields nor resampling.
    for (Sensor field : projection) {
      if (field.getSensorType() == SensorType.VARIANT && !compatible(config, field, devices)) {
        projection = replaceIncompatible(config, devices, projection, fields, pool, random);
        break;
      }
    }
    // Tree predicates name every device separately. Keep their fields consistent with SELECT.
    for (DeviceSchema device : devices) {
      device.setSensors(projection);
    }
  }

  private List<Sensor> replaceIncompatible(
      Config config,
      List<DeviceSchema> devices,
      List<Sensor> projection,
      List<Sensor> fields,
      List<Integer> pool,
      Random random)
      throws WorkloadException {
    int required = projection.size();
    Set<Sensor> selected = new LinkedHashSet<>();
    for (Sensor field : projection) {
      if (compatible(config, field, devices)) {
        selected.add(field);
      }
    }
    // Prefer unused columns on exactly the sampled devices.
    int start = random.nextInt(fields.size());
    for (int i = 0; i < fields.size() && selected.size() < required; i++) {
      Sensor field = fields.get((start + i) % fields.size());
      if (!projection.contains(field) && compatible(config, field, devices)) {
        selected.add(field);
      }
    }
    if (selected.size() == required) {
      return List.copyOf(selected);
    }

    // The original devices have too few compatible fields. Keep the ordinary fields and
    // try the sampled VARIANT columns first, then other columns within the same device pool.
    selected.removeIf(s -> s.getSensorType() == SensorType.VARIANT);
    Set<Sensor> candidates = new LinkedHashSet<>(projection);
    candidates.addAll(fields);
    candidates.removeIf(s -> s.getSensorType() != SensorType.VARIANT);
    DeviceSearch search = new DeviceSearch(config, List.copyOf(candidates), devices.size(), random);
    int needed = required - selected.size();
    List<Integer> ids = search.find(search.eligibleDevices(pool, needed), 0, needed, selected);
    if (!ids.isEmpty()) {
      List<Sensor> result = List.copyOf(selected);
      devices.clear();
      for (int id : ids) {
        devices.add(new DeviceSchema(id, result, MetaUtil.getTags(id)));
      }
      return result;
    }
    throw new WorkloadException(
        "Cannot select "
            + required
            + " "
            + this
            + " fields for "
            + devices.size()
            + " devices. Check QUERY_DEVICE_NUM, QUERY_SENSOR_NUM and VARIANT_DATATYPE_PROPORTION.");
  }

  /** Only created when even replacing columns could not satisfy the sampled devices. */
  private final class DeviceSearch {
    private final Config config;
    private final List<Sensor> candidates;
    private final int deviceCount;
    private final Random random;

    private DeviceSearch(Config config, List<Sensor> candidates, int deviceCount, Random random) {
      this.config = config;
      this.candidates = candidates;
      this.deviceCount = deviceCount;
      this.random = random;
    }

    // Discard devices with too few usable fields before trying combinations on a wide schema.
    private List<Integer> eligibleDevices(List<Integer> pool, int needed) {
      if (needed == 1) {
        return pool;
      }
      List<Integer> eligible = new ArrayList<>();
      for (int id : pool) {
        int missing = needed;
        for (int i = 0; missing <= candidates.size() - i; i++) {
          VariantColumn column = config.getVariantColumn(candidates.get(i).getName());
          if (family(column.sensor(id).getSensorType(), config.getIoTDB_DIALECT_MODE()) == null) {
            continue;
          }
          missing--;
          if (missing == 0) {
            eligible.add(id);
            break;
          }
        }
      }
      return eligible;
    }

    // A field can be valid on its own but have too few common devices with any other field.
    // Backtrack in that case. Never visit permutations of the same field combination.
    private List<Integer> find(List<Integer> pool, int from, int needed, Set<Sensor> selected) {
      if (pool.size() < deviceCount) {
        return List.of();
      }
      for (int index = from; index <= candidates.size() - needed; index++) {
        Sensor field = candidates.get(index);
        VariantColumn column = config.getVariantColumn(field.getName());
        Map<SensorType, List<Integer>> families = new EnumMap<>(SensorType.class);
        int start = random.nextInt(pool.size());
        for (int i = 0; i < pool.size(); i++) {
          int id = pool.get((start + i) % pool.size());
          SensorType key =
              family(column.sensor(id).getSensorType(), config.getIoTDB_DIALECT_MODE());
          if (key == null) {
            continue;
          }
          List<Integer> group = families.computeIfAbsent(key, k -> new ArrayList<>());
          group.add(id);
          if (needed == 1 && group.size() == deviceCount) {
            selected.add(field);
            return group;
          }
        }
        for (List<Integer> group : families.values()) {
          if (group.size() < deviceCount) {
            continue;
          }
          selected.add(field);
          List<Integer> result = find(group, index + 1, needed - 1, selected);
          if (!result.isEmpty()) {
            return result;
          }
          selected.remove(field);
          // A field usable by the entire pool imposes no constraint. Skipping it cannot help.
          if (group.size() == pool.size()) {
            return List.of();
          }
        }
      }
      return List.of();
    }
  }
}
