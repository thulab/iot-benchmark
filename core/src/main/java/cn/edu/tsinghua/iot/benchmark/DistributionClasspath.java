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

package cn.edu.tsinghua.iot.benchmark;

import cn.edu.tsinghua.iot.benchmark.tsdb.DBConfig;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBSwitch;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBType;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.Properties;
import java.util.Set;

/** Prints the database JAR directories needed by an all-in-one launch. */
public final class DistributionClasspath {
  private DistributionClasspath() {}

  public static void main(String[] args) {
    if (args.length != 2) {
      System.err.println("Expected the configuration and library directories.");
      System.exit(1);
    }
    try {
      System.out.println(databaseClasspath(Path.of(args[0]), Path.of(args[1])));
    } catch (IOException | RuntimeException e) {
      System.err.println(e.getMessage());
      System.exit(1);
    }
  }

  static String databaseClasspath(Path configDirectory, Path libDirectory) throws IOException {
    Properties settings = new Properties();
    try (InputStream input = Files.newInputStream(configDirectory.resolve("config.properties"))) {
      settings.load(input);
    }
    String defaultSwitch = new DBConfig().getDB_SWITCH().toString();
    Set<String> entries = new LinkedHashSet<>();
    DBSwitch primary = DBSwitch.getDBType(settings.getProperty("DB_SWITCH", defaultSwitch));
    addModule(primary, libDirectory, entries);
    if (Boolean.parseBoolean(settings.getProperty("IS_DOUBLE_WRITE"))) {
      DBSwitch secondary =
          DBSwitch.getDBType(settings.getProperty("ANOTHER_DB_SWITCH", defaultSwitch));
      DBType type = primary.getType();
      if (type == secondary.getType()
          && (type == DBType.IoTDB || type == DBType.DolphinDB)
          && primary.getVersion() != secondary.getVersion()) {
        throw new IllegalArgumentException(
            "All-in-One cannot load different " + type + " client versions in a single process");
      }
      addModule(secondary, libDirectory, entries);
    }
    entries.add(libDirectory.resolve("core") + File.separator + "*");
    entries.add(configDirectory.toString());
    return String.join(File.pathSeparator, entries);
  }

  private static void addModule(DBSwitch mode, Path libDirectory, Set<String> entries) {
    String module =
        switch (mode) {
          case DB_IOT_200_REST,
                  DB_IOT_200_JDBC,
                  DB_IOT_200_SESSION_BY_TABLET,
                  DB_IOT_200_SESSION_BY_RECORD,
                  DB_IOT_200_SESSION_BY_RECORDS ->
              "iotdb-2.0";
          case DB_IOT_130_REST,
                  DB_IOT_130_JDBC,
                  DB_IOT_130_SESSION_BY_TABLET,
                  DB_IOT_130_SESSION_BY_RECORD,
                  DB_IOT_130_SESSION_BY_RECORDS ->
              "iotdb-1.3";
          case DB_INFLUX -> "influxdb";
          case DB_INFLUX_2 -> "influxdb-2.0";
          case DB_OPENTS -> "opentsdb";
          case DB_CNOS -> "cnosdb";
          case DB_KAIROS -> "kairosdb";
          case DB_TIMESCALE -> "timescaledb";
          case DB_TIMESCALE_CLUSTER -> "timescaledb-cluster";
          case DB_TDENGINE -> "tdengine";
          case DB_TDENGINE_3 -> "tdengine-3.0";
          case DB_QUESTDB -> "questdb";
          case DB_MSSQLSERVER -> "mssqlserver";
          case DB_VICTORIAMETRICS -> "victoriametrics";
          case DB_DOLPHINDB_2_MTW, DB_DOLPHINDB_2_PTA -> "dolphindb-2.0";
          case DB_DOLPHINDB_3_MTW, DB_DOLPHINDB_3_PTA -> "dolphindb-3.0";
          case DB_SQLITE -> "sqlite";
          case DB_FAKE, DB_SelfCheck -> null;
          default ->
              throw new IllegalArgumentException(
                  "Database adapter is unavailable in this distribution: " + mode);
        };
    if (module != null) {
      Path adapter = libDirectory.resolve(module);
      if (!Files.isDirectory(adapter)) {
        throw new IllegalArgumentException("Database adapter directory is missing: " + adapter);
      }
      entries.add(adapter + File.separator + "*");
    }
  }
}
