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

import cn.edu.tsinghua.iot.benchmark.BenchmarkTestBase;
import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.Batch;
import cn.edu.tsinghua.iot.benchmark.entity.DeviceSummary;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.ColumnCategory;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.measurement.Measurement;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.tsdb.fakedb.FakeDB;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.AggRangeValueQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.DeviceQuery;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.RangeQuery;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

/**
 * Regression tests for the {@link DBWrapper} correctness defects #8/#9/#11/#12 from the core
 * review.
 *
 * <p>{@code DBWrapper.databases} is private and only populated through {@link DBFactory}
 * reflection, so these tests inject {@link FakeDB}-based doubles via the {@link DBWrapper#forTest}
 * seam and read the per-operation counters back from {@link DBWrapper#getMeasurement()}.
 */
public class DBWrapperTest extends BenchmarkTestBase {

  private static final Config config = ConfigDescriptor.getInstance().getConfig();

  private boolean originalUseMeasurement;

  @Before
  public void enableMeasurement() {
    // The wrapper only records operation counters when measurement is enabled.
    originalUseMeasurement = config.isUSE_MEASUREMENT();
    config.setUSE_MEASUREMENT(true);
  }

  @After
  public void restoreConfig() {
    config.setUSE_MEASUREMENT(originalUseMeasurement);
  }

  /**
   * #8 — A database that cannot be initialized must abort the run, not leave {@code databases}
   * empty so the benchmark "succeeds" while writing nothing.
   *
   * <p>The default {@link DBConfig} points at an IoTDB switch whose adapter class lives in a
   * separate module and is absent from the core test classpath, so {@link DBFactory#getDatabase}
   * fails for it.
   */
  @Test
  public void constructionFailureMustNotBeSilent() {
    List<DBConfig> configs = Collections.singletonList(new DBConfig());
    try {
      new DBWrapper(configs);
      fail(
          "DBWrapper must fail fast when a database cannot be initialized; otherwise it runs "
              + "against an empty database list and silently writes nothing");
    } catch (IllegalStateException expected) {
      // expected once #8 is fixed
    }
  }

  /**
   * #9 — {@code aggRangeValueQuery} measured the query outside the per-database loop, counting only
   * the last database. Every other query method counts once per database; this asserts the parity.
   */
  @Test
  public void aggRangeValueQueryCountsEveryDatabaseLikeItsSiblings() {
    List<IDatabase> twoDatabases = Arrays.<IDatabase>asList(new FakeDB(), new FakeDB());
    DBWrapper wrapper = DBWrapper.forTest(twoDatabases);

    wrapper.aggRangeQuery(new AggRangeQuery(new ArrayList<>(), 0L, 1L, "avg"));
    wrapper.aggRangeValueQuery(new AggRangeValueQuery(new ArrayList<>(), 0L, 1L, "avg", 0.0));

    Measurement measurement = wrapper.getMeasurement();
    assertEquals(
        "sanity: the correct sibling counts once per database",
        2L,
        measurement.getOkOperationNum(Operation.AGG_RANGE_QUERY));
    assertEquals(
        "aggRangeValueQuery must count once per database, like every other query method",
        measurement.getOkOperationNum(Operation.AGG_RANGE_QUERY),
        measurement.getOkOperationNum(Operation.AGG_RANGE_VALUE_QUERY));
  }

  /**
   * #11 — When the last database returns a null summary, the original code dereferenced the stale
   * {@code deviceSummary} reference outside the try/catch and threw {@link NullPointerException}.
   * The agreed-upon summary from the databases that did answer must be returned instead.
   */
  @Test
  public void deviceSummaryMustNotThrowWhenSomeDatabasesReturnNull() throws Exception {
    DeviceSummary summary = new DeviceSummary("d_0", 10, 0L, 100L);
    List<IDatabase> databases =
        Arrays.<IDatabase>asList(new FixedSummaryDB(summary), new FixedSummaryDB(null));
    DBWrapper wrapper = DBWrapper.forTest(databases);

    assertEquals(summary, wrapper.deviceSummary(new DeviceQuery()));
  }

  /** #11 — With no usable summary at all, the wrapper must return null gracefully, not crash. */
  @Test
  public void deviceSummaryReturnsNullWhenAllDatabasesReturnNull() throws Exception {
    List<IDatabase> databases =
        Arrays.<IDatabase>asList(new FixedSummaryDB(null), new FixedSummaryDB(null));
    DBWrapper wrapper = DBWrapper.forTest(databases);

    assertNull(wrapper.deviceSummary(new DeviceQuery()));
  }

  /**
   * #12 — {@code doPointComparison} indexed {@code statuses.get(1)} with no size guard, so a single
   * configured database made every device query throw and be recorded as a failure. With one
   * database the comparison must be skipped and the query counted as a success.
   */
  @Test
  public void deviceQueryWithSingleDatabaseIsNotCountedAsFailure() throws Exception {
    List<IDatabase> singleDatabase = Collections.<IDatabase>singletonList(new RecordReturningDB());
    DBWrapper wrapper = DBWrapper.forTest(singleDatabase);

    DeviceSchema deviceSchema = new DeviceSchema();
    deviceSchema.setDevice("d_0");
    wrapper.deviceQuery(new DeviceQuery(deviceSchema));

    Measurement measurement = wrapper.getMeasurement();
    assertEquals(
        "single-database device query must not be recorded as a failure",
        0L,
        measurement.getFailOperationNum(Operation.DEVICE_QUERY));
    assertEquals(1L, measurement.getOkOperationNum(Operation.DEVICE_QUERY));
  }

  @Test
  public void differentReadResultsAreCountedAsFailedComparisons() throws Exception {
    DeviceSchema schema = new DeviceSchema();
    schema.setDevice("d_0");
    DBWrapper wrapper =
        DBWrapper.forTest(List.of(new RecordReturningDB(), new RecordReturningDB(2)));
    Status status = wrapper.deviceQuery(new DeviceQuery(schema));
    assertFalse(status.isOk());
    assertEquals(0, wrapper.getMeasurement().getOkOperationNum(Operation.DEVICE_QUERY));
    assertEquals(1, wrapper.getMeasurement().getFailOperationNum(Operation.DEVICE_QUERY));
  }

  @Test
  public void failedAdapterWithoutExceptionIsCountedOnceAndReturnsFailure() {
    FakeDB failed =
        new FakeDB() {
          @Override
          public Status rangeQuery(RangeQuery query) {
            return new Status(false);
          }
        };
    DBWrapper wrapper = DBWrapper.forTest(List.of(failed, new FakeDB()));
    Status status = wrapper.rangeQuery(new RangeQuery(List.of(), 0L, 1L));
    assertFalse(status.isOk());
    assertEquals(1, wrapper.getMeasurement().getOkOperationNum(Operation.RANGE_QUERY));
    assertEquals(1, wrapper.getMeasurement().getFailOperationNum(Operation.RANGE_QUERY));
  }

  /** Returns a preset (possibly null) device summary, ignoring the query. */
  private static class FixedSummaryDB extends FakeDB {
    private final DeviceSummary summary;

    FixedSummaryDB(DeviceSummary summary) {
      this.summary = summary;
    }

    @Override
    public DeviceSummary deviceSummary(DeviceQuery deviceQuery) {
      return summary;
    }
  }

  /** Returns a successful device query with a single record row. */
  private static class RecordReturningDB extends FakeDB {
    private final int value;

    RecordReturningDB() {
      this(1);
    }

    RecordReturningDB(int value) {
      this.value = value;
    }

    @Override
    public Status deviceQuery(DeviceQuery deviceQuery) {
      List<List<Object>> records = new ArrayList<>();
      List<Object> row = new ArrayList<>();
      row.add(0L);
      row.add(value);
      records.add(row);
      return new Status(true, 1, "fake-sql", records);
    }
  }

  /**
   * Sparse matrix write: the ingestion counters must reflect the non-null cells only. {@code
   * Batch.pointNum()} reports the 6 reserved cells, but 2 of them are null and are never sent, so
   * the wrapper has to record 4. Counting the reserved cells instead would inflate the reported
   * throughput by 1/(1 - NULL_RATIO) - at the {@code NULL_RATIO=0.9} the PR documents, roughly ten
   * times the real figure.
   */
  @Test
  public void insertOneBatchCountsOnlyNonNullCells() throws Exception {
    double originalNullRatio = config.getNULL_RATIO();
    config.setNULL_RATIO(0.5);
    try {
      DeviceSchema schema = new DeviceSchema();
      schema.setDevice("d_0");
      schema.setSensors(
          Arrays.asList(
              new Sensor("s1", SensorType.DOUBLE, ColumnCategory.FIELD),
              new Sensor("s2", SensorType.INT64, ColumnCategory.FIELD)));
      List<Record> records =
          Arrays.asList(
              new Record(0, new ArrayList<>(Arrays.asList(null, 1L))),
              new Record(1, new ArrayList<>(Arrays.asList(2.5D, null))),
              new Record(2, new ArrayList<>(Arrays.asList(3.5D, 3L))));
      Batch batch = new Batch(schema, records);

      assertEquals("the batch reserves six cells", 6L, batch.pointNum());
      assertEquals("two cells are null, so four carry a value", 4L, batch.nonNullPointNum());

      DBWrapper wrapper = DBWrapper.forTest(Collections.<IDatabase>singletonList(new FakeDB()));
      wrapper.insertOneBatch(batch);

      Measurement measurement = wrapper.getMeasurement();
      assertEquals(
          "ingestion must count the four non-null cells, not the six reserved ones",
          4L,
          measurement.getOkPointNum(Operation.INGESTION));
    } finally {
      config.setNULL_RATIO(originalNullRatio);
    }
  }

  /** A dense batch must still report every reserved cell, i.e. the fix must not lose points. */
  @Test
  public void insertOneBatchCountsEveryCellWhenDense() throws Exception {
    double originalNullRatio = config.getNULL_RATIO();
    config.setNULL_RATIO(0.0);
    try {
      DeviceSchema schema = new DeviceSchema();
      schema.setDevice("d_0");
      schema.setSensors(
          Arrays.asList(
              new Sensor("s1", SensorType.DOUBLE, ColumnCategory.FIELD),
              new Sensor("s2", SensorType.INT64, ColumnCategory.FIELD)));
      List<Record> records =
          Arrays.asList(
              new Record(0, new ArrayList<>(Arrays.asList(1.5D, 1L))),
              new Record(1, new ArrayList<>(Arrays.asList(2.5D, 2L))),
              new Record(2, new ArrayList<>(Arrays.asList(3.5D, 3L))));
      Batch batch = new Batch(schema, records);

      DBWrapper wrapper = DBWrapper.forTest(Collections.<IDatabase>singletonList(new FakeDB()));
      wrapper.insertOneBatch(batch);

      assertEquals(
          "a dense batch must still report all six cells",
          6L,
          wrapper.getMeasurement().getOkPointNum(Operation.INGESTION));
    } finally {
      config.setNULL_RATIO(originalNullRatio);
    }
  }
}
