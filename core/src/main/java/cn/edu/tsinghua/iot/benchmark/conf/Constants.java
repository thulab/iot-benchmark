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

package cn.edu.tsinghua.iot.benchmark.conf;

import cn.edu.tsinghua.iot.benchmark.utils.TimeUtils;

/** The constants of system */
public class Constants {
  private static final Config config = ConfigDescriptor.getInstance().getConfig();
  public static final long START_TIMESTAMP =
      TimeUtils.convertDateStrToTimestamp(config.getSTART_TIME());
  public static final String CONSOLE_PREFIX = "iot-benchmark>";

  public static final String BENCHMARK_HOME = "BENCHMARK_HOME";
  public static final String BENCHMARK_CONF = "benchmark-conf";

  public static final String MYSQL_DRIVENAME = "com.mysql.cj.jdbc.Driver";

  /** Properties when generate data */
  public static final String SCHEMA_PATH = "schema.txt";

  public static final String INFO_PATH = "info.txt";

  /** support test data persistence */
  public static final String TDP_NONE = "None";

  public static final String TDP_IOTDB = "IoTDB";
  public static final String TDP_MYSQL = "MySQL";
  public static final String TDP_CSV = "CSV";

  /** device and storage group assignment */
  public static final String MOD_SG_ASSIGN_MODE = "mod";

  public static final String HASH_SG_ASSIGN_MODE = "hash";
  public static final String DIV_SG_ASSIGN_MODE = "div";

  public static final String IOTDB200 = "cn.edu.tsinghua.iot.benchmark.iotdb200.IoTDB";
  public static final String IOTDB200_REST_CLASS =
      "cn.edu.tsinghua.iot.benchmark.iotdb200.IoTDBRestAPI";

  public static final String IOTDB130_REST_CLASS =
      "cn.edu.tsinghua.iot.benchmark.iotdb130.IoTDBRestAPI";
  public static final String IOTDB130_JDBC_CLASS = "cn.edu.tsinghua.iot.benchmark.iotdb130.IoTDB";
  public static final String IOTDB130_SESSION_CLASS =
      "cn.edu.tsinghua.iot.benchmark.iotdb130.IoTDBSession";

  public static final String IOTDB110_JDBC_CLASS = "cn.edu.tsinghua.iot.benchmark.iotdb110.IoTDB";
  public static final String IOTDB110_SESSION_CLASS =
      "cn.edu.tsinghua.iot.benchmark.iotdb110.IoTDBSession";

  public static final String IOTDB100_JDBC_CLASS = "cn.edu.tsinghua.iot.benchmark.iotdb100.IoTDB";
  public static final String IOTDB100_SESSION_CLASS =
      "cn.edu.tsinghua.iot.benchmark.iotdb100.IoTDBSession";

  public static final String INFLUXDB_CLASS = "cn.edu.tsinghua.iot.benchmark.influxdb.InfluxDB";
  public static final String INFLUXDB2_CLASS = "cn.edu.tsinghua.iot.benchmark.influxdb2.InfluxDB";
  public static final String CNOSDB_CLASS = "cn.edu.tsinghua.iot.benchmark.cnosdb.CnosDB";
  public static final String FAKEDB_CLASS = "cn.edu.tsinghua.iot.benchmark.tsdb.fakedb.FakeDB";
  public static final String KAIROSDB_CLASS = "cn.edu.tsinghua.iot.benchmark.kairosdb.KairosDB";
  public static final String OPENTSDB_CLASS = "cn.edu.tsinghua.iot.benchmark.opentsdb.OpenTSDB";
  public static final String TIMESCALEDB_CLASS =
      "cn.edu.tsinghua.iot.benchmark.timescaledb.TimescaleDB";
  public static final String TIMESCALEDB_CLUSTER_CLASS =
      "cn.edu.tsinghua.iot.benchmark.timescaledbCluster.TimescaleDB";

  public static final String TDENGINE_CLASS = "cn.edu.tsinghua.iot.benchmark.tdengine.TDengine";
  public static final String TDENGINE3_CLASS = "cn.edu.tsinghua.iot.benchmark.tdengine3.TDengine";
  public static final String MSSQLSERVER_CLASS =
      "cn.edu.tsinghua.iot.benchmark.mssqlserver.MsSQLServerDB";
  public static final String VICTORIAMETRICS =
      "cn.edu.tsinghua.iot.benchmark.victoriametrics.VictoriaMetrics";
  public static final String QUESTDB_CLASS = "cn.edu.tsinghua.iot.benchmark.questdb.QuestDB";
  public static final String DOLPHINDB3_CLASS =
      "cn.edu.tsinghua.iot.benchmark.dolphindb3.DolphinDB";
  public static final String DOLPHINDB2_CLASS =
      "cn.edu.tsinghua.iot.benchmark.dolphindb2.DolphinDB";
  public static final String SQLITE_CLASS = "cn.edu.tsinghua.iot.benchmark.sqlite.SqliteDB";
  public static final String PI_ARCHIVE_CLASS = "cn.edu.tsinghua.iot.benchmark.piarchive.PIArchive";
  public static final String IGINX_CLASS = "cn.edu.tsinghua.iot.benchmark.iginx.IginX";
  public static final String SELF_CHECK_CLASS = "cn.edu.tsinghua.iot.benchmark.tsdb.self.SelfCheck";

  public static final String MAX_TIME = "max_time";
  public static final String MIN_TIME = "min_time";
  public static final String TIME_DURATION = "time_duration";
  public static final String MAX_VALUE = "max_value";
  public static final String MIN_VALUE = "min_value";
  public static final String FIRST_VALUE = "first_value";
  public static final String LAST_VALUE = "last_value";

  public static final String LAST_BY = "last_by";
  public static final String FIRST_BY = "first_by";
  public static final String MAX_AGG = "max";
  public static final String MIN_AGG = "min";
  public static final String LAST = "last";
  public static final String FIRST = "first";
  public static final String COUNT = "count";
  public static final String MAX_BY = "max_by";
  public static final String MIN_BY = "min_by";

  public static final String UNION = "union";
  public static final String UNION_DISTINCT = "union distinct";
  public static final String UNION_ALL = "union all";
  public static final String INTERSECT = "intersect";
  public static final String INTERSECT_DISTINCT = "intersect distinct";
  public static final String INTERSECT_ALL = "intersect all";
  public static final String EXCEPT = "except";
  public static final String EXCEPT_DISTINCT = "except distinct";
  public static final String EXCEPT_ALL = "except all";
}
