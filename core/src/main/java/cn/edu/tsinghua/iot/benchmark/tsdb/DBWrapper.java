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

package cn.edu.tsinghua.iot.benchmark.tsdb;

import cn.edu.tsinghua.iot.benchmark.client.generate.RecordComparator;
import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.DeviceSummary;
import cn.edu.tsinghua.iot.benchmark.exception.DBConnectException;
import cn.edu.tsinghua.iot.benchmark.measurement.Measurement;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.measurement.persistence.PersistenceFactory;
import cn.edu.tsinghua.iot.benchmark.measurement.persistence.TestDataPersistence;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeValueQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggValueQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.DeviceQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.GroupByQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.LatestPointQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.PreciseQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.Query;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.RangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.SetOpQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.ValueRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.VerificationQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class DBWrapper implements IDatabase {

  private static final Logger LOGGER = LoggerFactory.getLogger(DBWrapper.class);
  private static Config config = ConfigDescriptor.getInstance().getConfig();

  private static final double NANO_TO_SECOND = 1000000000.0d;
  private static final double NANO_TO_MILLIS = 1000000.0d;
  private static final String ERROR_LOG = "Failed to do {} because unexpected exception: ";

  private List<IDatabase> databases = new ArrayList<>();
  private final Measurement measurement = new Measurement();
  private TestDataPersistence recorder;

  /** Use DBFactory to get database */
  public DBWrapper(List<DBConfig> dbConfigs) {
    DBFactory dbFactory = new DBFactory();
    for (DBConfig dbConfig : dbConfigs) {
      try {
        // getDatabase never returns null: it returns an instance or throws.
        databases.add(dbFactory.getDatabase(dbConfig));
      } catch (Exception e) {
        // Fail fast. Swallowing this leaves databases empty so every later operation no-ops and
        // the benchmark "succeeds" while reading/writing nothing.
        throw new IllegalStateException(
            "Failed to initialize database " + dbConfig.getDB_SWITCH(), e);
      }
    }
    PersistenceFactory persistenceFactory = new PersistenceFactory();
    recorder = persistenceFactory.getPersistence();
  }

  /**
   * Test seam: build a wrapper around already-instantiated databases, bypassing {@link DBFactory}.
   * Lets unit tests inject fake {@link IDatabase} doubles with controllable return values, which
   * the public {@code List<DBConfig>} constructor (reflection via DBFactory) cannot do.
   */
  static DBWrapper forTest(List<IDatabase> databases) {
    DBWrapper dbWrapper = new DBWrapper(new ArrayList<DBConfig>());
    dbWrapper.databases = databases;
    return dbWrapper;
  }

  public Measurement getMeasurement() {
    return measurement;
  }

  @Override
  public Status insertOneBatch(IBatch batch) throws DBConnectException {
    Status result = new Status(true);
    Operation operation = Operation.INGESTION;
    for (IDatabase database : databases) {
      long start = System.nanoTime();
      Status status;
      try {
        status = requireStatus(database.insertOneBatchWithCheck(batch));
      } catch (DBConnectException e) {
        throw e;
      } catch (Exception e) {
        status = new Status(false, e, "Failed to insert batch");
      }
      batch.reset();
      measureOneBatch(status, operation, batch, start);
      if (result.isOk()) {
        result = status;
      }
    }
    return result;
  }

  private static Status requireStatus(Status status) {
    if (status == null) {
      return new Status(false, null, "Database adapter returned no status");
    }
    return status;
  }

  private static String failureMessage(Status status) {
    if (status.getErrorMessage() != null) {
      return status.getErrorMessage();
    }
    return status.getException() == null
        ? "Database operation failed"
        : status.getException().toString();
  }

  /** Measure one batch */
  private Status measureOneBatch(Status status, Operation operation, IBatch batch, long start) {
    long end = System.nanoTime();
    status.setTimeCost(end - start);
    // Sparse writes (NULL_RATIO > 0) omit null cells from the request, so only the non-null ones
    // may be reported as written points; otherwise the throughput would be inflated by 1/(1 -
    // NULL_RATIO).
    long pointNum = batch.nonNullPointNum();
    if (status.isOk()) {
      measureOkOperation(status, operation, pointNum, batch.getDeviceSchema().getDevice());
      if (!config.isIS_QUIET_MODE()) {
        double timeInMillis = status.getTimeCost() / NANO_TO_MILLIS;
        String formatTimeInMillis = String.format("%.2f", timeInMillis);
        double throughput = pointNum * 1000 / timeInMillis;
        LOGGER.info(
            "{} insert one batch latency (device: {}, sg: {}) ,{}, ms, throughput ,{}, points/s",
            Thread.currentThread().getName(),
            batch.getDeviceSchema().getDevice(),
            batch.getDeviceSchema().getGroup(),
            formatTimeInMillis,
            throughput);
      }
    } else {
      measurement.addFailOperationNum(operation);
      measurement.addFailPointNum(operation, pointNum);
      recorder.saveOperationResultAsync(
          operation.getName(),
          0,
          pointNum,
          0,
          failureMessage(status),
          batch.getDeviceSchema().getDevice());
      LOGGER.error("Insert batch failed: {}", failureMessage(status), status.getException());
    }
    return status;
  }

  @Override
  public Status preciseQuery(PreciseQuery preciseQuery) {
    return executeQuery(
        preciseQuery,
        Operation.PRECISE_QUERY,
        firstDevice(preciseQuery.getDeviceSchema()),
        database -> database.preciseQuery(preciseQuery));
  }

  @Override
  public Status rangeQuery(RangeQuery rangeQuery) {
    return executeQuery(
        rangeQuery,
        Operation.RANGE_QUERY,
        firstDevice(rangeQuery.getDeviceSchema()),
        database -> database.rangeQuery(rangeQuery));
  }

  @Override
  public Status valueRangeQuery(ValueRangeQuery valueRangeQuery) {
    return executeQuery(
        valueRangeQuery,
        Operation.VALUE_RANGE_QUERY,
        firstDevice(valueRangeQuery.getDeviceSchema()),
        database -> database.valueRangeQuery(valueRangeQuery));
  }

  @Override
  public Status aggRangeQuery(AggRangeQuery aggRangeQuery) {
    return executeQuery(
        aggRangeQuery,
        Operation.AGG_RANGE_QUERY,
        firstDevice(aggRangeQuery.getDeviceSchema()),
        database -> database.aggRangeQuery(aggRangeQuery));
  }

  @Override
  public Status aggValueQuery(AggValueQuery aggValueQuery) {
    return executeQuery(
        aggValueQuery,
        Operation.AGG_VALUE_QUERY,
        firstDevice(aggValueQuery.getDeviceSchema()),
        database -> database.aggValueQuery(aggValueQuery));
  }

  @Override
  public Status aggRangeValueQuery(AggRangeValueQuery aggRangeValueQuery) {
    return executeQuery(
        aggRangeValueQuery,
        Operation.AGG_RANGE_VALUE_QUERY,
        firstDevice(aggRangeValueQuery.getDeviceSchema()),
        database -> database.aggRangeValueQuery(aggRangeValueQuery));
  }

  @Override
  public Status groupByQuery(GroupByQuery groupByQuery) {
    return executeQuery(
        groupByQuery,
        Operation.GROUP_BY_QUERY,
        firstDevice(groupByQuery.getDeviceSchema()),
        database -> database.groupByQuery(groupByQuery));
  }

  @Override
  public Status groupByQueryOrderByDesc(GroupByQuery groupByQuery) {
    return executeQuery(
        groupByQuery,
        Operation.GROUP_BY_QUERY_ORDER_BY_TIME_DESC,
        firstDevice(groupByQuery.getDeviceSchema()),
        database -> database.groupByQueryOrderByDesc(groupByQuery));
  }

  @Override
  public Status latestPointQuery(LatestPointQuery latestPointQuery) {
    return executeQuery(
        latestPointQuery,
        Operation.LATEST_POINT_QUERY,
        firstDevice(latestPointQuery.getDeviceSchema()),
        database -> database.latestPointQuery(latestPointQuery));
  }

  @Override
  public Status rangeQueryOrderByDesc(RangeQuery rangeQuery) {
    return executeQuery(
        rangeQuery,
        Operation.RANGE_QUERY_ORDER_BY_TIME_DESC,
        firstDevice(rangeQuery.getDeviceSchema()),
        database -> database.rangeQueryOrderByDesc(rangeQuery));
  }

  @Override
  public Status valueRangeQueryOrderByDesc(ValueRangeQuery valueRangeQuery) {
    return executeQuery(
        valueRangeQuery,
        Operation.VALUE_RANGE_QUERY_ORDER_BY_TIME_DESC,
        firstDevice(valueRangeQuery.getDeviceSchema()),
        database -> database.valueRangeQueryOrderByDesc(valueRangeQuery));
  }

  @Override
  public Status setOpQuery(SetOpQuery setOpQuery) {
    List<RangeQuery> children = setOpQuery.getChildRangeQueries();
    return executeQuery(
        setOpQuery,
        Operation.SET_OP_QUERY,
        children.isEmpty() ? "No Device" : firstDevice(children.get(0).getDeviceSchema()),
        database -> database.setOpQuery(setOpQuery));
  }

  @Override
  public Status verificationQuery(VerificationQuery verificationQuery) {
    return executeQuery(
        verificationQuery,
        Operation.VERIFICATION_QUERY,
        verificationQuery.getDeviceSchema().getDevice(),
        database -> database.verificationQuery(verificationQuery));
  }

  @Override
  public Status deviceQuery(DeviceQuery deviceQuery) throws SQLException {
    return executeQuery(
        deviceQuery,
        Operation.DEVICE_QUERY,
        deviceQuery.getDeviceSchema().getDevice(),
        database -> database.deviceQuery(deviceQuery));
  }

  @FunctionalInterface
  private interface DatabaseQuery {
    Status execute(IDatabase database) throws SQLException, TsdbException;
  }

  private static String firstDevice(List<DeviceSchema> schemas) {
    return schemas.isEmpty() ? "No Device" : schemas.get(0).getDevice();
  }

  private Status executeQuery(
      Query query, Operation operation, String device, DatabaseQuery execute) {
    List<Status> statuses = new ArrayList<>();
    Status result = new Status(true);
    for (IDatabase database : databases) {
      long start = System.nanoTime();
      Status status;
      try {
        status = requireStatus(execute.execute(database));
      } catch (Exception e) {
        status = new Status(false, e, "Database query failed");
      }
      status.setTimeCost(System.nanoTime() - start);
      statuses.add(status);
      if (result.isOk()) {
        result = status;
      }
    }
    if (result.isOk() && statuses.size() >= 2) {
      boolean matches;
      try {
        matches =
            query instanceof DeviceQuery
                ? doPointComparison(statuses, (DeviceQuery) query)
                : !config.isIS_COMPARISON() || doComparisonByRecord(query, operation, statuses);
      } catch (RuntimeException e) {
        Status failure = new Status(false, e, "Could not compare database query results");
        handleQueryOperation(failure, operation, device);
        return failure;
      }
      if (!matches) {
        Status failure =
            new Status(false, null, "Database query results differ or are unavailable");
        handleQueryOperation(failure, operation, device);
        return failure;
      }
    }
    for (Status status : statuses) {
      handleQueryOperation(status, operation, device);
    }
    return result;
  }

  @Override
  public DeviceSummary deviceSummary(DeviceQuery deviceQuery) throws SQLException, TsdbException {
    DeviceSummary deviceSummary = null;
    try {
      List<DeviceSummary> deviceSummaries = new ArrayList<>();
      for (IDatabase database : databases) {
        DeviceSummary summary = database.deviceSummary(deviceQuery);
        if (summary == null) {
          LOGGER.error("Failed to get summary: {}", database.getClass().getName());
          continue;
        }
        deviceSummaries.add(summary);
      }
      if (deviceSummaries.isEmpty()) {
        LOGGER.error("No device summary obtained from any database.");
        return null;
      }
      deviceSummary = deviceSummaries.get(0);
      for (int i = 1; i < deviceSummaries.size(); i++) {
        if (!deviceSummary.equals(deviceSummaries.get(i))) {
          LOGGER.error("Error number of different database: ");
          LOGGER.error("DB1:" + deviceSummary);
          LOGGER.error("DB2:" + deviceSummaries.get(i));
          return null;
        }
      }
    } catch (Exception e) {
      LOGGER.error("Failed to get summary of device", e);
      return null;
    }
    LOGGER.info("Device Summary:" + deviceSummary);
    return deviceSummary;
  }

  @Override
  public void init() throws TsdbException {
    for (IDatabase database : databases) {
      database.init();
    }
  }

  @Override
  public void cleanup() throws TsdbException {
    // start cleanup database
    for (IDatabase database : databases) {
      database.cleanup();
    }
    // waiting for deletion of database
    try {
      LOGGER.info("Waiting {}ms for old data deletion.", config.getINIT_WAIT_TIME());
      Thread.sleep(config.getINIT_WAIT_TIME());
    } catch (InterruptedException e) {
      LOGGER.warn("Failed to wait {}ms for old data deletion.", config.getINIT_WAIT_TIME());
      throw new TsdbException(e);
    }
  }

  @Override
  public void close() throws TsdbException {
    for (IDatabase database : databases) {
      database.close();
    }
    if (recorder != null) {
      recorder.closeAsync();
    }
  }

  @Override
  public Double registerSchema(List<DeviceSchema> schemaList) throws TsdbException {
    double createSchemaTimeInSecond = 0.0;
    LOGGER.info("Registering schema...");
    try {
      for (IDatabase database : databases) {
        Double registerTime = database.registerSchema(schemaList);
        if (null == registerTime) {
          LOGGER.error("Failed to create schema for {}.", database.getClass().getName());
          return null;
        }
        createSchemaTimeInSecond = Math.max(createSchemaTimeInSecond, registerTime);
      }
      measurement.setCreateSchemaFinishTime(createSchemaTimeInSecond);
    } catch (Exception e) {
      measurement.setCreateSchemaFinishTime(0.0);
      throw new TsdbException(e);
    }
    return createSchemaTimeInSecond;
  }

  /** Measure ok operation 1. operation is execute as expected way 2. occurs expected exception */
  private void measureOkOperation(
      Status status, Operation operation, long okPointNum, String device) {
    double latencyInMillis = status.getTimeCost() / NANO_TO_MILLIS;
    if (config.isUSE_MEASUREMENT()) {
      if (latencyInMillis < 0) {
        LOGGER.warn(
            "Operation {} may have exception since the latency is negative, set it to zero",
            operation.getName());
        latencyInMillis = 0;
      }
      measurement.addOperationLatency(operation, latencyInMillis);
      measurement.addOkOperationNum(operation);
      measurement.addOkPointNum(operation, okPointNum);
    }
    recorder.saveOperationResultAsync(
        operation.getName(), okPointNum, 0, latencyInMillis, "", device);
  }

  private boolean doPointComparison(List<Status> statuses, DeviceQuery deviceQuery) {
    long start = System.nanoTime();
    Status first = statuses.get(0);
    Status second = statuses.get(1);
    List<List<Object>> records1 = first.getRecords();
    List<List<Object>> records2 = second.getRecords();
    if (records1 == null || records2 == null || records1.size() != records2.size()) {
      LOGGER.error(
          "Different or missing row counts for device query: {}", deviceQuery.getQueryAttrs());
      return false;
    }
    long points = 0;
    for (int i = 0; i < records1.size(); i++) {
      List<Object> row = records1.get(i);
      if (!rowsMatch(row, records2.get(i))) {
        LOGGER.error(
            "Different results at row {} for device query: {}", i, deviceQuery.getQueryAttrs());
        return false;
      }
      points += Math.max(0, row.size() - 1);
    }
    long elapsed = System.nanoTime() - start;
    first.setTimeCost(elapsed + first.getTimeCost());
    second.setTimeCost(elapsed + second.getTimeCost());
    first.setQueryResultPointNum(points);
    second.setQueryResultPointNum(points);
    return true;
  }

  private static boolean rowsMatch(List<Object> first, List<Object> second) {
    if (first.size() != second.size()) {
      return false;
    }
    for (int i = 0; i < first.size(); i++) {
      Object left = first.get(i);
      Object right = second.get(i);
      if (!Objects.deepEquals(left, right)
          && (left == null || right == null || !left.toString().equals(right.toString()))) {
        return false;
      }
    }
    return true;
  }

  private boolean doComparisonByRecord(Query query, Operation operation, List<Status> statuses) {
    Status first = statuses.get(0);
    Status second = statuses.get(1);
    if (first.getRecords() == null || second.getRecords() == null) {
      return false;
    }
    boolean allowZeroRows = hasDifference(operation);
    if (!allowZeroRows && first.getQueryResultPointNum() != second.getQueryResultPointNum()) {
      doErrorLog(query.getClass().getSimpleName(), first, second);
      return false;
    }
    List<List<Object>> records1 = new ArrayList<>(first.getRecords());
    List<List<Object>> records2 = new ArrayList<>(second.getRecords());
    if (!(query instanceof RangeQuery) || !((RangeQuery) query).isDesc()) {
      records1.sort(new RecordComparator());
      records2.sort(new RecordComparator());
    }
    int next = 0;
    for (List<Object> row : records1) {
      if (next < records2.size() && rowsMatch(row, records2.get(next))) {
        next++;
      } else if (!allowZeroRows
          || row.isEmpty()
          || !"0".equals(String.valueOf(row.get(row.size() - 1)))) {
        doErrorLog(query.getClass().getSimpleName(), first, second);
        return false;
      }
    }
    if (next != records2.size()) {
      doErrorLog(query.getClass().getSimpleName(), first, second);
      return false;
    }
    return true;
  }

  private boolean hasDifference(Operation operation) {
    switch (operation) {
      case GROUP_BY_QUERY:
      case AGG_RANGE_QUERY:
      case AGG_RANGE_VALUE_QUERY:
      case AGG_VALUE_QUERY:
        return true;
      default:
        return false;
    }
  }

  private void doErrorLog(String queryName, Status status1, Status status2) {
    LOGGER.error(
        queryName
            + " DB1 point: "
            + status1.getQueryResultPointNum()
            + " and DB2 point: "
            + status2.getQueryResultPointNum()
            + "\n"
            + config.getDbConfig().getDB_SWITCH()
            + ":"
            + status1.getSql()
            + "\n"
            + config.getANOTHER_DBConfig().getDB_SWITCH()
            + ":"
            + status2.getSql());
  }

  /** Handle unexpected exception */
  public void handleQueryOperation(Status status, Operation operation, String device) {
    if (status.isOk()) {
      measureOkOperation(status, operation, status.getQueryResultPointNum(), device);
      if (!config.isIS_QUIET_MODE()) {
        double timeInMillis = status.getTimeCost() / NANO_TO_MILLIS;
        String formatTimeInMillis = String.format("%.2f", timeInMillis);
        String currentThread = Thread.currentThread().getName();
        LOGGER.info(
            "{} complete {} with latency ,{}, ms ,{}, result points",
            currentThread,
            operation,
            formatTimeInMillis,
            status.getQueryResultPointNum());
      }
    } else {
      LOGGER.error("Execution fail: {}", failureMessage(status), status.getException());
      if (config.isUSE_MEASUREMENT()) {
        measurement.addFailOperationNum(operation);
      }
      // currently, we do not have expected result point number for query
      recorder.saveOperationResultAsync(
          operation.getName(), 0, 0, 0, failureMessage(status), device);
    }
  }

  /**
   * Handle unexpected query exception
   *
   * @see DBWrapper
   */
  public void handleUnexpectedQueryException(Operation operation, Exception e, String device) {
    if (config.isUSE_MEASUREMENT()) {
      measurement.addFailOperationNum(operation);
      // currently, we do not have expected result point number for query
      LOGGER.error(ERROR_LOG, operation, e);
      recorder.saveOperationResultAsync(operation.getName(), 0, 0, 0, e.toString(), device);
    }
  }
}
