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
import cn.edu.tsinghua.iot.benchmark.conf.Constants;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.schema.MetaUtil;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBSwitch;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBType;
import cn.edu.tsinghua.iot.benchmark.utils.TimeUtils;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeValueQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggValueQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.DeviceQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.GroupByQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.LatestPointQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.PreciseQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.RangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.SetOpQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.ValueRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.VerificationQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class GenerateQueryWorkLoad extends QueryWorkLoad {

  private static final Logger LOGGER = LoggerFactory.getLogger(GenerateQueryWorkLoad.class);

  // A fixed MIN/MAX query can admit a VARIANT column that a numeric predicate cannot use.
  private enum Selection {
    ALL,
    VALUE,
    NUMERIC_VALUE,
    AGGREGATE;

    private volatile List<DeviceSchema> cached;
  }

  private final Random queryDeviceRandom;
  private final Random querySensorRandom;
  private static final long timeStampConst =
      TimeUtils.getTimestampConst(config.getTIMESTAMP_PRECISION());
  private static final AtomicInteger nowDeviceId =
      new AtomicInteger(config.getFIRST_DEVICE_INDEX());
  private Long currentWriteTimestamp = null;
  private final Map<Operation, AtomicLong> operationLoops = new ConcurrentHashMap<>();
  private static final Map<Integer, List<Integer>> tableDeviceMap = initTableDeviceMap();

  /** Tree queries can fall back to devices in another group. Table queries never use this list. */
  private static class TreeDevices {
    static final List<Integer> ALL =
        tableDeviceMap.values().stream().flatMap(List::stream).toList();
  }

  public GenerateQueryWorkLoad(int id) {
    super(id);
    this.queryDeviceRandom = new Random(config.getQUERY_SEED() + id);
    this.querySensorRandom = new Random(config.getQUERY_SEED() + id);
    for (Operation operation : Operation.values()) {
      operationLoops.put(operation, new AtomicLong(0L));
    }
  }

  @Override
  public PreciseQuery getPreciseQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(true, config.isENABLE_FIXED_QUERY());
    long timestamp = getQueryStartTimestamp(Operation.PRECISE_QUERY);
    return new PreciseQuery(queryDevices, timestamp);
  }

  public List<DeviceSchema> getQueryDeviceSchema(boolean typeAllow, boolean fixedSql)
      throws WorkloadException {
    return getQueryDeviceSchema(typeAllow ? Selection.ALL : Selection.VALUE, fixedSql);
  }

  private List<DeviceSchema> getAggregateDevices(boolean typeAllow) throws WorkloadException {
    return getQueryDeviceSchema(
        typeAllow ? Selection.ALL : Selection.AGGREGATE, config.isENABLE_FIXED_QUERY());
  }

  private Selection valueAggregateSelection() {
    return aggregateFilter(Operation.AGG_VALUE_QUERY) == VariantQueryFilter.NUMERIC
        ? Selection.NUMERIC_VALUE
        : Selection.VALUE;
  }

  private VariantQueryFilter aggregateFilter(Operation operation) {
    return config.getDbConfig().getDB_SWITCH().getType() == DBType.IoTDB
        ? VariantQueryFilter.forOperation(operation, config.getQUERY_AGGREGATE_FUN())
        : VariantQueryFilter.VALUE;
  }

  private List<DeviceSchema> getQueryDeviceSchema(Selection selection, boolean fixedSql)
      throws WorkloadException {
    if (!fixedSql) {
      return getQueryDeviceSchemaList(selection);
    }
    // Fixed numeric aggregates must never reuse a value-range query containing DATE or TIMESTAMP.
    if (selection == Selection.AGGREGATE && !config.hasVariant()) {
      selection = valueAggregateSelection();
    }
    if (selection.cached == null) {
      synchronized (selection) {
        if (selection.cached == null) {
          selection.cached = getQueryDeviceSchemaList(selection);
        }
      }
    }
    return selection.cached;
  }

  @Override
  public RangeQuery getRangeQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(true, config.isENABLE_FIXED_QUERY());
    long startTimestamp = getQueryStartTimestamp(Operation.RANGE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new RangeQuery(queryDevices, startTimestamp, endTimestamp);
  }

  /**
   * The setOpQuery(union, intersect, except) has left and right range, which have same time
   * attributes and different device range Every child's device in the deviceSchema should be
   * different, and number of column among every child query should be the same, and the data type
   * should be compatible
   */
  @Override
  public SetOpQuery getSetOpQuery() throws WorkloadException {

    long startTimestamp = getQueryStartTimestamp(Operation.RANGE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();

    List<RangeQuery> childRangeQueries = new ArrayList<>();
    int querySetOpNum = config.getQUERY_SET_OP_NUM();
    if (querySetOpNum < config.getQUERY_SET_LEAST_OP_NUM()) {
      throw new IllegalArgumentException(
          "the number of child set in set operation must be greater than or equal to 2");
    }

    List<DeviceSchema> firstQueryDeviceSchema =
        getQueryDeviceSchema(true, config.isENABLE_FIXED_QUERY());
    DeviceSchema firstDeviceSchema = firstQueryDeviceSchema.get(0);

    for (int i = 0; i < querySetOpNum; i++) {

      List<DeviceSchema> copiedDeviceSchema = new ArrayList<>();
      List<DeviceSchema> childQueryDevices = getQueryDeviceSchema(true, false);
      for (DeviceSchema childDeviceSchema : childQueryDevices) {
        copiedDeviceSchema.add(
            new DeviceSchema(
                childDeviceSchema.getDeviceId(),
                firstDeviceSchema.getSensors(),
                firstDeviceSchema.getTags()));
      }

      childRangeQueries.add(new RangeQuery(copiedDeviceSchema, startTimestamp, endTimestamp));
    }

    return new SetOpQuery(childRangeQueries, config.getQUERY_SET_OP_TYPE());
  }

  @Override
  public ValueRangeQuery getValueRangeQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(false, config.isENABLE_FIXED_QUERY());
    long startTimestamp = getQueryStartTimestamp(Operation.VALUE_RANGE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new ValueRangeQuery(
        queryDevices, startTimestamp, endTimestamp, config.getQUERY_LOWER_VALUE());
  }

  @Override
  public AggRangeQuery getAggRangeQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices =
        getAggregateDevices(config.getQUERY_AGGREGATE_FUN().startsWith("count"));
    long startTimestamp = getQueryStartTimestamp(Operation.AGG_RANGE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new AggRangeQuery(
        queryDevices, startTimestamp, endTimestamp, config.getQUERY_AGGREGATE_FUN());
  }

  @Override
  public AggValueQuery getAggValueQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices =
        getQueryDeviceSchema(valueAggregateSelection(), config.isENABLE_FIXED_QUERY());
    return new AggValueQuery(
        queryDevices, config.getQUERY_AGGREGATE_FUN(), config.getQUERY_LOWER_VALUE());
  }

  @Override
  public AggRangeValueQuery getAggRangeValueQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices =
        getQueryDeviceSchema(valueAggregateSelection(), config.isENABLE_FIXED_QUERY());
    long startTimestamp = getQueryStartTimestamp(Operation.AGG_RANGE_VALUE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new AggRangeValueQuery(
        queryDevices,
        startTimestamp,
        endTimestamp,
        config.getQUERY_AGGREGATE_FUN(),
        config.getQUERY_LOWER_VALUE());
  }

  @Override
  public GroupByQuery getGroupByQuery() throws WorkloadException {
    boolean typeAllow = false;
    if (config.getQUERY_AGGREGATE_FUN().contains("count")) {
      typeAllow = true;
    }
    if (config.getDbConfig().getDB_SWITCH() == DBSwitch.DB_INFLUX_2
        || (config.isIS_DOUBLE_WRITE()
            && config.getANOTHER_DBConfig().getDB_SWITCH() == DBSwitch.DB_INFLUX_2)) {
      typeAllow = false;
    }
    List<DeviceSchema> queryDevices = getAggregateDevices(typeAllow);
    long startTimestamp = getQueryStartTimestamp(Operation.GROUP_BY_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new GroupByQuery(
        queryDevices,
        startTimestamp,
        endTimestamp,
        config.getQUERY_AGGREGATE_FUN(),
        config.getGROUP_BY_TIME_UNIT());
  }

  @Override
  public LatestPointQuery getLatestPointQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(true, config.isENABLE_FIXED_QUERY());
    long startTimestamp = getQueryStartTimestamp(Operation.LATEST_POINT_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new LatestPointQuery(
        queryDevices, startTimestamp, endTimestamp, config.getQUERY_AGGREGATE_FUN());
  }

  @Override
  public VerificationQuery getVerifiedQuery(IBatch batch) throws WorkloadException {
    return new VerificationQuery(batch);
  }

  @Override
  public DeviceQuery getDeviceQuery() {
    Integer deviceId = nowDeviceId.getAndIncrement();
    if (deviceId >= config.getFIRST_DEVICE_INDEX() + config.getDEVICE_NUMBER()) {
      return null;
    }
    DeviceSchema deviceSchema =
        new DeviceSchema(deviceId, config.getSENSORS(), MetaUtil.getTags(deviceId));
    return new DeviceQuery(deviceSchema);
  }

  @Override
  public void updateTime(long currentTimestamp) {
    this.currentWriteTimestamp = currentTimestamp;
  }

  private long getQueryStartTimestamp(Operation operation) {
    if (currentWriteTimestamp != null) {
      if (operation == Operation.PRECISE_QUERY) {
        return currentWriteTimestamp;
      } else {
        return currentWriteTimestamp >= config.getQUERY_INTERVAL()
            ? currentWriteTimestamp - config.getQUERY_INTERVAL()
            : 0;
      }
    }
    long currentQueryLoop = operationLoops.get(operation).getAndIncrement();
    long timestampOffset = 0;
    if (!config.isENABLE_FIXED_QUERY()) {
      timestampOffset = currentQueryLoop * config.getSTEP_SIZE() * config.getPOINT_STEP();
    }
    return Constants.START_TIMESTAMP * timeStampConst + timestampOffset;
  }

  /** Sample the original query first. Resolve types only for VARIANT fields used in the SQL. */
  private List<DeviceSchema> getQueryDeviceSchemaList(Selection selection)
      throws WorkloadException {
    checkQuerySchemaParams();
    VariantQueryFilter filter =
        switch (selection) {
          case ALL -> VariantQueryFilter.ANY;
          case VALUE -> VariantQueryFilter.VALUE;
          case NUMERIC_VALUE -> VariantQueryFilter.NUMERIC;
          case AGGREGATE -> aggregateFilter(Operation.AGG_RANGE_QUERY);
        };
    boolean selectedVariant = false;
    List<Sensor> projection = null;
    List<DeviceSchema> queryDevices = new ArrayList<>();
    List<Integer> queryDeviceIds = new ArrayList<>();
    List<Sensor> sensors = config.getSENSORS();
    int deviceId =
        queryDeviceRandom.nextInt(config.getDEVICE_NUMBER()) + config.getFIRST_DEVICE_INDEX();
    int tableId =
        MetaUtil.mappingId(deviceId, config.getDEVICE_NUMBER(), config.getIoTDB_TABLE_NUMBER());
    List<Integer> devices = tableDeviceMap.get(tableId);

    // Tree queries may span groups. Table queries must stay within one table.
    if (config.getQUERY_DEVICE_NUM() > devices.size()
        && config.getIoTDB_DIALECT_MODE() == SQLDialect.TREE) {
      devices = TreeDevices.ALL;
    }
    int target = Math.min(devices.size(), config.getQUERY_DEVICE_NUM());
    while (queryDevices.size() < target && queryDeviceIds.size() < devices.size()) {
      // get a device belong to [first_device_index, first_device_index + device_number)
      deviceId = devices.get(queryDeviceRandom.nextInt(devices.size()));
      // avoid duplicate
      if (!queryDeviceIds.contains(deviceId)) {
        queryDeviceIds.add(deviceId);
      } else {
        continue;
      }
      List<Sensor> querySensors = new ArrayList<>();
      List<Integer> querySensorIds = new ArrayList<>();
      while (querySensors.size() < Math.min(config.getSENSOR_NUMBER(), config.getQUERY_SENSOR_NUM())
          && querySensorIds.size() < config.getSENSOR_NUMBER()) {
        // getSensor belong to [0, sensor_number)
        int sensorId = querySensorRandom.nextInt(config.getSENSOR_NUMBER());
        // avoid duplicate
        if (!querySensorIds.contains(sensorId)) {
          querySensorIds.add(sensorId);
        } else {
          continue;
        }
        Sensor sensor = sensors.get(sensorId);
        if (selection != Selection.ALL) {
          SensorType sensorType = sensor.getSensorType();
          if (sensorType == SensorType.VARIANT) {
            // SELECT uses the first device's fields. Tree predicates also reference later devices.
            if (queryDevices.isEmpty()
                || (selection != Selection.AGGREGATE
                    && config.getIoTDB_DIALECT_MODE() == SQLDialect.TREE)) {
              selectedVariant = true;
            }
          } else if (!filter.allowsOrdinary(sensorType)) {
            continue;
          }
        }
        querySensors.add(sensor);
      }
      if (querySensors.size() != config.getQUERY_SENSOR_NUM()) {
        continue;
      }
      if (queryDevices.isEmpty()) {
        projection = querySensors;
      }
      DeviceSchema deviceSchema =
          new DeviceSchema(deviceId, querySensors, MetaUtil.getTags(deviceId));
      queryDevices.add(deviceSchema);
    }
    if (queryDevices.size() != target) {
      LOGGER.warn("There is no suitable sensor for query, please check INSERT_DATATYPE_PROPORTION");
      throw new WorkloadException(
          "There is no suitable sensor for query, please check INSERT_DATATYPE_PROPORTION");
    }
    if (selectedVariant && filter != VariantQueryFilter.ANY) {
      if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TREE
          && devices.size() < config.getDEVICE_NUMBER()) {
        devices = TreeDevices.ALL;
      }
      filter.select(config, queryDevices, projection, sensors, devices, querySensorRandom);
    }
    return queryDevices;
  }

  private static Map<Integer, List<Integer>> initTableDeviceMap() {
    Map<Integer, List<Integer>> tableDeviceMap = new ConcurrentHashMap<>();
    try {
      for (int index = 0; index < config.getDEVICE_NUMBER(); index++) {
        int deviceId = MetaUtil.getDeviceId(index);
        int tableId =
            MetaUtil.mappingId(deviceId, config.getDEVICE_NUMBER(), config.getIoTDB_TABLE_NUMBER());
        tableDeviceMap.computeIfAbsent(tableId, k -> new ArrayList<>()).add(deviceId);
      }
    } catch (WorkloadException e) {
      LOGGER.error(e.getMessage());
    }
    return tableDeviceMap;
  }

  private void checkQuerySchemaParams() throws WorkloadException {
    if (!(config.getQUERY_DEVICE_NUM() > 0
        && config.getQUERY_DEVICE_NUM() <= config.getDEVICE_NUMBER())) {
      throw new WorkloadException("getQUERY_DEVICE_NUM() is not correct, please check.");
    }
    if (!(config.getQUERY_SENSOR_NUM() > 0
        && config.getQUERY_SENSOR_NUM() <= config.getSENSOR_NUMBER())) {
      throw new WorkloadException("QUERY_SENSOR_NUM is not correct, please check.");
    }
  }
}
