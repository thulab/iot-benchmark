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
import cn.edu.tsinghua.iot.benchmark.utils.TimeUtils;
import cn.edu.tsinghua.iot.benchmark.utils.VariantValueUtils;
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

  private static volatile List<DeviceSchema> cachedQueryDeviceSchemaListTypeAllow = null;
  private static volatile List<DeviceSchema> cachedQueryDeviceSchemaListTypeFiltered = null;

  private final Random queryDeviceRandom;
  private final Random querySensorRandom;
  private static final long timeStampConst =
      TimeUtils.getTimestampConst(config.getTIMESTAMP_PRECISION());
  private static final AtomicInteger nowDeviceId =
      new AtomicInteger(config.getFIRST_DEVICE_INDEX());
  private Long currentWriteTimestamp = null;
  private final Map<Operation, AtomicLong> operationLoops = new ConcurrentHashMap<>();
  private static final Map<Integer, List<Integer>> tableDeviceMap = initTableDeviceMap();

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

  public List<DeviceSchema> getQueryDeviceSchema(boolean typeAllow, boolean fixedSQl)
      throws WorkloadException {
    if (!fixedSQl) {
      return getQueryDeviceSchemaList(typeAllow);
    }
    if (typeAllow) {
      if (cachedQueryDeviceSchemaListTypeAllow == null) {
        synchronized (GenerateQueryWorkLoad.class) {
          if (cachedQueryDeviceSchemaListTypeAllow == null) {
            cachedQueryDeviceSchemaListTypeAllow = getQueryDeviceSchemaList(typeAllow);
          }
        }
      }
      return cachedQueryDeviceSchemaListTypeAllow;
    } else {
      if (cachedQueryDeviceSchemaListTypeFiltered == null) {
        synchronized (GenerateQueryWorkLoad.class) {
          if (cachedQueryDeviceSchemaListTypeFiltered == null) {
            cachedQueryDeviceSchemaListTypeFiltered = getQueryDeviceSchemaList(typeAllow);
          }
        }
      }
      return cachedQueryDeviceSchemaListTypeFiltered;
    }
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
    List<Sensor> querySensors = firstDeviceSchema.getSensors();
    List<SensorType> variantTypeSignature =
        getVariantTypeSignature(firstDeviceSchema.getDeviceId(), querySensors);

    // Set-operation operands need matching concrete types for every VARIANT column.
    List<List<DeviceSchema>> childDeviceSchemas = new ArrayList<>();
    boolean variantTypesCompatible = true;
    for (int i = 0; i < querySetOpNum; i++) {
      List<DeviceSchema> childQueryDevices = getQueryDeviceSchema(true, false);
      childDeviceSchemas.add(childQueryDevices);
      if (!variantTypeSignature.isEmpty()) {
        List<DeviceSchema> compatibleDevices =
            getDevicesWithVariantTypes(childQueryDevices, querySensors, variantTypeSignature);
        if (compatibleDevices == null) {
          variantTypesCompatible = false;
        } else {
          childDeviceSchemas.set(i, compatibleDevices);
        }
      }
    }

    if (!variantTypeSignature.isEmpty() && !variantTypesCompatible) {
      querySensors = replaceVariantSensors(querySensors, false);
      childDeviceSchemas.clear();
      for (int i = 0; i < querySetOpNum; i++) {
        childDeviceSchemas.add(getQueryDeviceSchema(true, false));
      }
    }

    for (List<DeviceSchema> childQueryDevices : childDeviceSchemas) {
      List<DeviceSchema> copiedDeviceSchema = new ArrayList<>();
      for (DeviceSchema childDeviceSchema : childQueryDevices) {
        copiedDeviceSchema.add(
            new DeviceSchema(
                childDeviceSchema.getDeviceId(),
                new ArrayList<>(querySensors),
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
        getQueryDeviceSchema(
            config.getQUERY_AGGREGATE_FUN().startsWith("count"), config.isENABLE_FIXED_QUERY());
    long startTimestamp = getQueryStartTimestamp(Operation.AGG_RANGE_QUERY);
    long endTimestamp = startTimestamp + config.getQUERY_INTERVAL();
    return new AggRangeQuery(
        queryDevices, startTimestamp, endTimestamp, config.getQUERY_AGGREGATE_FUN());
  }

  @Override
  public AggValueQuery getAggValueQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(false, config.isENABLE_FIXED_QUERY());
    return new AggValueQuery(
        queryDevices, config.getQUERY_AGGREGATE_FUN(), config.getQUERY_LOWER_VALUE());
  }

  @Override
  public AggRangeValueQuery getAggRangeValueQuery() throws WorkloadException {
    List<DeviceSchema> queryDevices = getQueryDeviceSchema(false, config.isENABLE_FIXED_QUERY());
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
    List<DeviceSchema> queryDevices =
        getQueryDeviceSchema(typeAllow, config.isENABLE_FIXED_QUERY());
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

  /**
   * Return the list of deviceSchema.
   *
   * <p>TODO When multi-table query is supported, there is no need to.
   *
   * @param typeAllow true: allow generating BOOLEAN, text, and VARIANT sensors.
   */
  private List<DeviceSchema> getQueryDeviceSchemaList(boolean typeAllow) throws WorkloadException {
    checkQuerySchemaParams();
    List<DeviceSchema> queryDevices = new ArrayList<>();
    List<Integer> queryDeviceIds = new ArrayList<>();
    List<Sensor> sensors = config.getSENSORS();
    int deviceId =
        queryDeviceRandom.nextInt(config.getDEVICE_NUMBER()) + config.getFIRST_DEVICE_INDEX();
    int tableId =
        MetaUtil.mappingId(deviceId, config.getDEVICE_NUMBER(), config.getIoTDB_TABLE_NUMBER());
    List<Integer> devices = tableDeviceMap.get(tableId);
    if (containsVariantSensor(sensors)) {
      devices = new ArrayList<>();
      for (int tableDeviceId : getDeviceIdsInSameTable(deviceId)) {
        devices.add(tableDeviceId - config.getFIRST_DEVICE_INDEX());
      }
    }

    int deviceQueryMaxCount =
        (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE)
            ? config.getDEVICE_NUMBER()
                / Math.min(config.getIoTDB_TABLE_NUMBER(), config.getDEVICE_NUMBER())
            : config.getDEVICE_NUMBER();
    int queryDeviceTarget = Math.min(deviceQueryMaxCount, config.getQUERY_DEVICE_NUM());
    while (queryDevices.size() < Math.min(deviceQueryMaxCount, config.getQUERY_DEVICE_NUM())
        && queryDeviceIds.size() < deviceQueryMaxCount) {
      // get a device belong to [first_device_index, first_device_index + device_number)
      deviceId =
          devices.get(queryDeviceRandom.nextInt(devices.size())) + config.getFIRST_DEVICE_INDEX();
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
        if (!typeAllow) {
          SensorType sensorType = sensor.getSensorType();
          if (sensorType != SensorType.VARIANT && !isAllowedByStrictQuery(sensorType)) {
            continue;
          }
        }
        querySensors.add(sensor);
      }
      if (querySensors.size() != config.getQUERY_SENSOR_NUM()) {
        continue;
      }
      DeviceSchema deviceSchema =
          new DeviceSchema(deviceId, querySensors, MetaUtil.getTags(deviceId));
      queryDevices.add(deviceSchema);
    }
    // Numeric filters and aggregates apply the first device's VARIANT columns to every device.
    if (!typeAllow && !queryDevices.isEmpty()) {
      List<Sensor> firstSensors = queryDevices.get(0).getSensors();
      if (containsVariantSensorInAnyDevice(queryDevices)) {
        if (!containsVariantSensor(firstSensors)) {
          queryDevices = applySensorsToDevices(queryDevices, firstSensors);
        } else {
          List<DeviceSchema> compatibleDevices =
              getDevicesWithNumericVariantTypes(
                  queryDevices, firstSensors, queryDeviceTarget);
          if (compatibleDevices == null) {
            List<Sensor> replacementSensors = replaceVariantSensors(firstSensors, true);
            queryDevices = applySensorsToDevices(queryDevices, replacementSensors);
          } else {
            queryDevices = compatibleDevices;
          }
        }
      }
    }
    if (queryDevices.size() != Math.min(deviceQueryMaxCount, config.getQUERY_DEVICE_NUM())) {
      LOGGER.warn("There is no suitable sensor for query, please check INSERT_DATATYPE_PROPORTION");
      throw new WorkloadException(
          "There is no suitable sensor for query, please check INSERT_DATATYPE_PROPORTION");
    }
    return queryDevices;
  }

  private List<DeviceSchema> getDevicesWithNumericVariantTypes(
      List<DeviceSchema> selectedDevices, List<Sensor> querySensors, int queryDeviceTarget)
      throws WorkloadException {
    List<Integer> tableDevices = getDeviceIdsInSameTable(selectedDevices.get(0).getDeviceId());
    List<Integer> compatibleDeviceIds = new ArrayList<>();
    for (int deviceIndex : tableDevices) {
      int candidateDeviceId = deviceIndex;
      if (hasNumericVariantTypes(candidateDeviceId, querySensors)) {
        compatibleDeviceIds.add(candidateDeviceId);
      }
    }
    if (compatibleDeviceIds.size() < queryDeviceTarget) {
      return null;
    }

    List<DeviceSchema> compatibleDevices = new ArrayList<>();
    while (compatibleDevices.size() < queryDeviceTarget) {
      int candidateIndex = queryDeviceRandom.nextInt(compatibleDeviceIds.size());
      int candidateDeviceId = compatibleDeviceIds.remove(candidateIndex);
      compatibleDevices.add(
          new DeviceSchema(
              candidateDeviceId,
              new ArrayList<>(querySensors),
              MetaUtil.getTags(candidateDeviceId)));
    }
    return compatibleDevices;
  }

  private List<DeviceSchema> getDevicesWithVariantTypes(
      List<DeviceSchema> selectedDevices,
      List<Sensor> querySensors,
      List<SensorType> variantTypeSignature)
      throws WorkloadException {
    if (selectedDevices.isEmpty()) {
      return null;
    }
    DeviceSchema firstDevice = selectedDevices.get(0);
    List<Integer> tableDevices = getDeviceIdsInSameTable(firstDevice.getDeviceId());
    List<Integer> compatibleDeviceIds = new ArrayList<>();
    for (int candidateDeviceId : tableDevices) {
      if (getVariantTypeSignature(candidateDeviceId, querySensors)
          .equals(variantTypeSignature)) {
        compatibleDeviceIds.add(candidateDeviceId);
      }
    }
    if (compatibleDeviceIds.size() < selectedDevices.size()) {
      return null;
    }

    List<DeviceSchema> compatibleDevices = new ArrayList<>();
    while (compatibleDevices.size() < selectedDevices.size()) {
      int candidateIndex = queryDeviceRandom.nextInt(compatibleDeviceIds.size());
      int candidateDeviceId = compatibleDeviceIds.remove(candidateIndex);
      compatibleDevices.add(
          new DeviceSchema(
              candidateDeviceId,
              new ArrayList<>(querySensors),
              MetaUtil.getTags(candidateDeviceId)));
    }
    return compatibleDevices;
  }

  private List<Integer> getDeviceIdsInSameTable(int deviceId) throws WorkloadException {
    int tableId =
        MetaUtil.mappingId(deviceId, config.getDEVICE_NUMBER(), config.getIoTDB_TABLE_NUMBER());
    List<Integer> deviceIds = new ArrayList<>();
    for (int deviceIndex = 0; deviceIndex < config.getDEVICE_NUMBER(); deviceIndex++) {
      int candidateDeviceId = config.getFIRST_DEVICE_INDEX() + deviceIndex;
      if (MetaUtil.mappingId(
              candidateDeviceId, config.getDEVICE_NUMBER(), config.getIoTDB_TABLE_NUMBER())
          == tableId) {
        deviceIds.add(candidateDeviceId);
      }
    }
    return deviceIds;
  }

  private List<Sensor> replaceVariantSensors(List<Sensor> sensors, boolean strictQueryOnly)
      throws WorkloadException {
    List<Sensor> result = new ArrayList<>(sensors);
    Set<String> selectedSensorNames = new HashSet<>();
    for (Sensor sensor : sensors) {
      if (sensor.getSensorType() != SensorType.VARIANT) {
        selectedSensorNames.add(sensor.getName());
      }
    }
    for (int i = 0; i < result.size(); i++) {
      if (result.get(i).getSensorType() != SensorType.VARIANT) {
        continue;
      }
      List<Sensor> replacements = new ArrayList<>();
      for (Sensor candidate : config.getSENSORS()) {
        if (candidate.getSensorType() == SensorType.VARIANT
            || selectedSensorNames.contains(candidate.getName())) {
          continue;
        }
        if (strictQueryOnly && !isAllowedByStrictQuery(candidate.getSensorType())) {
          continue;
        }
        replacements.add(candidate);
      }
      if (replacements.isEmpty()) {
        throw new WorkloadException(
            "There is no suitable non-VARIANT sensor to replace an incompatible VARIANT sensor");
      }
      Sensor replacement = replacements.get(querySensorRandom.nextInt(replacements.size()));
      result.set(i, replacement);
      selectedSensorNames.add(replacement.getName());
    }
    return result;
  }

  private boolean isAllowedByStrictQuery(SensorType sensorType) {
    return sensorType != SensorType.BOOLEAN
        && sensorType != SensorType.TEXT
        && sensorType != SensorType.STRING
        && sensorType != SensorType.BLOB
        && sensorType != SensorType.VARIANT;
  }

  private boolean containsVariantSensorInAnyDevice(List<DeviceSchema> deviceSchemas) {
    for (DeviceSchema deviceSchema : deviceSchemas) {
      if (deviceSchema.getSensors().stream()
          .anyMatch(sensor -> sensor.getSensorType() == SensorType.VARIANT)) {
        return true;
      }
    }
    return false;
  }

  private boolean containsVariantSensor(List<Sensor> sensors) {
    return sensors.stream().anyMatch(sensor -> sensor.getSensorType() == SensorType.VARIANT);
  }

  private List<SensorType> getVariantTypeSignature(int deviceId, List<Sensor> sensors) {
    List<SensorType> signature = new ArrayList<>();
    for (Sensor sensor : sensors) {
      if (sensor.getSensorType() == SensorType.VARIANT) {
        int sensorId = MetaUtil.getSensorIdFromName(sensor.getName());
        signature.add(
            VariantValueUtils.getValueType(
                deviceId, sensorId, config.getVARIANT_VALUE_TYPE_PROPORTION()));
      }
    }
    return signature;
  }

  private boolean hasNumericVariantTypes(int deviceId, List<Sensor> sensors) {
    for (Sensor sensor : sensors) {
      if (sensor.getSensorType() == SensorType.VARIANT) {
        int sensorId = MetaUtil.getSensorIdFromName(sensor.getName());
        SensorType valueType =
            VariantValueUtils.getValueType(
                deviceId, sensorId, config.getVARIANT_VALUE_TYPE_PROPORTION());
        if (!VariantValueUtils.isNumericType(valueType)) {
          return false;
        }
      }
    }
    return true;
  }

  private List<DeviceSchema> applySensorsToDevices(
      List<DeviceSchema> deviceSchemas, List<Sensor> sensors) {
    List<DeviceSchema> result = new ArrayList<>(deviceSchemas.size());
    for (DeviceSchema deviceSchema : deviceSchemas) {
      result.add(
          new DeviceSchema(
              deviceSchema.getDeviceId(),
              new ArrayList<>(sensors),
              MetaUtil.getTags(deviceSchema.getDeviceId())));
    }
    return result;
  }

  private static Map<Integer, List<Integer>> initTableDeviceMap() {
    Map<Integer, List<Integer>> tableDeviceMap = new ConcurrentHashMap<>();
    try {
      for (int deviceId = 0; deviceId < config.getDEVICE_NUMBER(); deviceId++) {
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
