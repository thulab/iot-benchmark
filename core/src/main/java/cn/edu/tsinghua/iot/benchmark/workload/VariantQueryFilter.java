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

import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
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

/** Column eligibility shared by startup checks, the initial draw and VARIANT fallback. */
public enum VariantQueryFilter {
  /** All fields, including ordinary text and boolean fields. */
  ANY,
  /** Ordinary fields are filtered, but every VARIANT field qualifies regardless of its values. */
  ANY_VARIANT,
  VALUE,
  NUMERIC,
  ORDERABLE;

  // Bound backtracking by work, not wall-clock time, so QUERY_SEED remains reproducible.
  private static final int MAX_TYPE_LOOKUPS = 50_000_000;

  public static VariantQueryFilter forOperation(Operation operation, String function) {
    return switch (operation) {
      case VALUE_RANGE_QUERY, VALUE_RANGE_QUERY_ORDER_BY_TIME_DESC -> VALUE;
      case AGG_VALUE_QUERY, AGG_RANGE_VALUE_QUERY ->
          forAggregate(operation, function) == NUMERIC ? NUMERIC : VALUE;
      case AGG_RANGE_QUERY, GROUP_BY_QUERY, GROUP_BY_QUERY_ORDER_BY_TIME_DESC ->
          forAggregate(operation, function);
      default -> ANY;
    };
  }

  static boolean isCountAggregate(Operation operation, String function) {
    String name = function.toLowerCase(Locale.ROOT);
    return switch (operation) {
      case GROUP_BY_QUERY, GROUP_BY_QUERY_ORDER_BY_TIME_DESC -> name.contains("count");
      default -> name.startsWith("count");
    };
  }

  private static VariantQueryFilter forAggregate(Operation operation, String function) {
    if (isCountAggregate(operation, function)) {
      return ANY;
    }
    return switch (function.toLowerCase(Locale.ROOT)) {
      case "first",
              "last",
              "first_value",
              "last_value",
              "first_by",
              "last_by",
              "min_time",
              "max_time",
              "time_duration",
              "mode" ->
          ANY_VARIANT;
      case "min", "max", "min_value", "max_value" -> ORDERABLE;
      default -> NUMERIC;
    };
  }

  public boolean requiresDeviceTypes() {
    return this != ANY && this != ANY_VARIANT;
  }

  public boolean allowsOrdinary(SensorType type) {
    if (this == ANY) {
      return true;
    }
    return switch (type) {
      case INT32, INT64, FLOAT, DOUBLE -> true;
      case DATE, TIMESTAMP -> this != NUMERIC;
      case OBJECT -> this == ANY_VARIANT;
      default -> false;
    };
  }

  /** Maximum devices sharing a compatible type family in one VARIANT column. */
  public int largestGroup(int[] counts, SQLDialect dialect) {
    int[] totals = new int[counts.length];
    int largest = 0;
    for (int i = 0; i < counts.length; i++) {
      SensorType key = family(SensorType.getType(i), dialect);
      if (key != null) {
        totals[key.ordinal()] += counts[i];
        largest = Math.max(largest, totals[key.ordinal()]);
      }
    }
    return largest;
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
      return allowsOrdinary(field.getSensorType());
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
    if (!requiresDeviceTypes()) {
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
    DeviceSearch search =
        new DeviceSearch(config, List.copyOf(candidates), devices.size(), required, random);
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
    throw selectionFailure(required, devices.size(), "");
  }

  private WorkloadException selectionFailure(int required, int deviceCount, String reason) {
    return new WorkloadException(
        "Cannot select "
            + required
            + " "
            + this
            + " fields for "
            + deviceCount
            + " devices"
            + reason
            + ". Check QUERY_DEVICE_NUM, QUERY_SENSOR_NUM and VARIANT_DATATYPE_PROPORTION.");
  }

  /** Only created when even replacing columns could not satisfy the sampled devices. */
  private final class DeviceSearch {
    private final Config config;
    private final List<Sensor> candidates;
    private final int deviceCount;
    private final Random random;
    private final int fieldCount;
    private int remaining = MAX_TYPE_LOOKUPS;

    private DeviceSearch(
        Config config, List<Sensor> candidates, int deviceCount, int fieldCount, Random random) {
      this.config = config;
      this.candidates = candidates;
      this.deviceCount = deviceCount;
      this.fieldCount = fieldCount;
      this.random = random;
    }

    private SensorType lookup(VariantColumn column, int id) throws WorkloadException {
      if (remaining == 0) {
        throw selectionFailure(
            fieldCount, deviceCount, " within " + MAX_TYPE_LOOKUPS + " type lookups");
      }
      remaining--;
      return family(column.sensor(id).getSensorType(), config.getIoTDB_DIALECT_MODE());
    }

    // Discard devices with too few usable fields before trying combinations on a wide schema.
    private List<Integer> eligibleDevices(List<Integer> pool, int needed) throws WorkloadException {
      if (needed == 1) {
        return pool;
      }
      List<Integer> eligible = new ArrayList<>();
      for (int id : pool) {
        int missing = needed;
        for (int i = 0; missing <= candidates.size() - i; i++) {
          VariantColumn column = config.getVariantColumn(candidates.get(i).getName());
          if (lookup(column, id) == null) {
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
    private List<Integer> find(List<Integer> pool, int from, int needed, Set<Sensor> selected)
        throws WorkloadException {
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
          SensorType key = lookup(column, id);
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
