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

import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SensorType;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.mode.enums.BenchmarkMode;
import cn.edu.tsinghua.iot.benchmark.schema.VariantColumn;
import cn.edu.tsinghua.iot.benchmark.tsdb.DBConfig;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBSwitch;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBType;
import cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBVersion;
import cn.edu.tsinghua.iot.benchmark.utils.CommonAlgorithms;
import cn.edu.tsinghua.iot.benchmark.workload.VariantQueryFilter;
import cn.edu.tsinghua.iot.benchmark.workload.enums.OutOfOrderMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.stream.Collectors;

import static cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBInsertMode.INSERT_USE_JDBC;
import static cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBInsertMode.INSERT_USE_REST;
import static cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBInsertMode.INSERT_USE_SESSION_RECORDS;
import static cn.edu.tsinghua.iot.benchmark.tsdb.enums.DBInsertMode.INSERT_USE_SESSION_TABLET;

public class ConfigDescriptor {
  private static final Logger LOGGER = LoggerFactory.getLogger(ConfigDescriptor.class);

  private final Config config;

  private static class ConfigDescriptorHolder {
    private static final ConfigDescriptor INSTANCE = new ConfigDescriptor();
  }

  private ConfigDescriptor() {
    config = new Config();
    // load properties and call init methods
    loadProps();
    // check properties
    if (!checkConfig()) {
      System.exit(1);
    }
    config.initInnerFunction();
    config.initSensorCodes();
    config.initSensorFunction();
  }

  public static ConfigDescriptor getInstance() {
    return ConfigDescriptorHolder.INSTANCE;
  }

  public Config getConfig() {
    return config;
  }

  /** load properties from config.properties */
  private void loadProps() {
    StringBuilder builder = new StringBuilder();
    builder.append(System.getProperty(Constants.BENCHMARK_CONF, "configuration/conf"));
    if (builder.length() != 0) {
      builder.append("/").append("config.properties");
      InputStream inputStream;
      try {
        inputStream = new FileInputStream(builder.toString());
      } catch (FileNotFoundException e) {
        LOGGER.warn("Fail to find config file {}", builder.toString());
        return;
      }
      Properties properties = new Properties();
      try {
        properties.load(inputStream);
        config.setIoTDB_DIALECT_MODE(
            SQLDialect.getSQLDialect(
                properties.getProperty("IoTDB_DIALECT_MODE", config.getIoTDB_DIALECT_MODE() + "")));
        config.setIS_DELETE_DATA(
            Boolean.parseBoolean(
                properties.getProperty("IS_DELETE_DATA", config.isIS_DELETE_DATA() + "")));
        config.setINIT_WAIT_TIME(
            Long.parseLong(
                properties.getProperty("INIT_WAIT_TIME", config.getINIT_WAIT_TIME() + "")));
        config.setLOOP(Long.parseLong(properties.getProperty("LOOP", config.getLOOP() + "")));
        config.setBENCHMARK_WORK_MODE(
            BenchmarkMode.getBenchmarkMode(
                properties.getProperty(
                    "BENCHMARK_WORK_MODE", config.getBENCHMARK_WORK_MODE() + "")));
        config.setREST_AUTHORIZATION(
            properties.getProperty("REST_AUTHORIZATION", config.getREST_AUTHORIZATION()));
        String restAuthorization = System.getenv("BENCHMARK_REST_AUTHORIZATION");
        if (restAuthorization != null && !restAuthorization.isEmpty()) {
          config.setREST_AUTHORIZATION(restAuthorization);
        }
        config.setREST_PORT(
            Integer.parseInt(properties.getProperty("REST_PORT", config.getREST_PORT() + "")));
        config.setTEST_MAX_TIME(
            Long.parseLong(
                properties.getProperty("TEST_MAX_TIME", config.getTEST_MAX_TIME() + "")));
        config.setUSE_MEASUREMENT(
            Boolean.parseBoolean(
                properties.getProperty("USE_MEASUREMENT", config.isUSE_MEASUREMENT() + "")));
        config.setRESULT_PRECISION(
            Double.parseDouble(
                properties.getProperty("RESULT_PRECISION", config.getRESULT_PRECISION() + "")));

        config.setDB_SWITCH(
            DBSwitch.getDBType(
                properties.getProperty("DB_SWITCH", config.getDbConfig().getDB_SWITCH() + "")));
        String hosts = properties.getProperty("HOST", config.getDbConfig().getHOSTString());
        config.setHOST(Arrays.asList(hosts.split(",")));
        String ports = properties.getProperty("PORT", config.getDbConfig().getPORTString());
        config.setPORT(Arrays.asList(ports.split(",")));
        config.setUSERNAME(properties.getProperty("USERNAME", config.getDbConfig().getUSERNAME()));
        config.setPASSWORD(properties.getProperty("PASSWORD", config.getDbConfig().getPASSWORD()));
        config.setDB_NAME(properties.getProperty("DB_NAME", config.getDbConfig().getDB_NAME()));
        config.setTOKEN(properties.getProperty("TOKEN", config.getDbConfig().getTOKEN()));

        config.setIS_DOUBLE_WRITE(
            Boolean.parseBoolean(
                properties.getProperty("IS_DOUBLE_WRITE", config.isIS_DOUBLE_WRITE() + "")));
        if (config.isIS_DOUBLE_WRITE()) {
          config.setANOTHER_DB_SWITCH(
              DBSwitch.getDBType(
                  properties.getProperty(
                      "ANOTHER_DB_SWITCH", config.getANOTHER_DBConfig().getDB_SWITCH() + "")));
          String anotherHosts =
              properties.getProperty("ANOTHER_HOST", config.getANOTHER_DBConfig().getHOST() + "");
          config.setANOTHER_HOST(Arrays.asList(anotherHosts.split(",")));
          String anotherPorts =
              properties.getProperty("ANOTHER_PORT", config.getANOTHER_DBConfig().getPORT() + "");
          config.setANOTHER_PORT(Arrays.asList(anotherPorts.split(",")));
          config.setANOTHER_USERNAME(
              properties.getProperty(
                  "ANOTHER_USERNAME", config.getANOTHER_DBConfig().getUSERNAME()));
          config.setANOTHER_PASSWORD(
              properties.getProperty(
                  "ANOTHER_PASSWORD", config.getANOTHER_DBConfig().getPASSWORD()));
          config.setANOTHER_DB_NAME(
              properties.getProperty("ANOTHER_DB_NAME", config.getANOTHER_DBConfig().getDB_NAME()));
          config.setANOTHER_TOKEN(
              properties.getProperty("ANOTHER_TOKEN", config.getANOTHER_DBConfig().getTOKEN()));
          config.setIS_COMPARISON(
              Boolean.parseBoolean(
                  properties.getProperty("IS_COMPARISON", config.isIS_COMPARISON() + "")));
          config.setIS_POINT_COMPARISON(
              Boolean.parseBoolean(
                  properties.getProperty(
                      "IS_POINT_COMPARISON", config.isIS_POINT_COMPARISON() + "")));
          if (config.isIS_POINT_COMPARISON()) {
            config.setVERIFICATION_STEP_SIZE(
                Integer.parseInt(
                    properties.getProperty(
                        "VERIFICATION_STEP_SIZE", config.getVERIFICATION_STEP_SIZE() + "")));
          }
        }

        config.setKAFKA_LOCATION(
            properties.getProperty("KAFKA_LOCATION", config.getKAFKA_LOCATION() + ""));
        config.setZOOKEEPER_LOCATION(
            properties.getProperty("ZOOKEEPER_LOCATION", config.getZOOKEEPER_LOCATION() + ""));
        config.setTOPIC_NAME(properties.getProperty("TOPIC_NAME", config.getTOPIC_NAME()));

        config.setPOINT_STEP(
            Long.parseLong(properties.getProperty("POINT_STEP", config.getPOINT_STEP() + "")));
        config.setTIMESTAMP_PRECISION(
            properties.getProperty("TIMESTAMP_PRECISION", config.getTIMESTAMP_PRECISION() + ""));
        // check whether is able to run in this precision
        switch (config.getTIMESTAMP_PRECISION()) {
          case "ms":
            break;
          case "us":
          case "ns":
            if (config.getDbConfig().getDB_SWITCH().getType() != DBType.IoTDB
                && config.getDbConfig().getDB_SWITCH().getType() != DBType.InfluxDB) {
              throw new RuntimeException(
                  "The database "
                      + config.getDbConfig().getDB_SWITCH()
                      + " can't use us/ns precision");
            }
            break;
          default:
            throw new RuntimeException(
                "not support timestamp precision: " + config.getTIMESTAMP_PRECISION());
        }

        config.setSTRING_LENGTH(
            Integer.parseInt(
                properties.getProperty("STRING_LENGTH", config.getSTRING_LENGTH() + "")));
        config.setOBJECT_LENGTH(
            Integer.parseInt(
                properties.getProperty("OBJECT_LENGTH", config.getOBJECT_LENGTH() + "")));
        config.setOBJECT_QUERY_FULL_CONTENT(
            Boolean.parseBoolean(
                properties.getProperty(
                    "OBJECT_QUERY_FULL_CONTENT", config.isOBJECT_QUERY_FULL_CONTENT() + "")));
        config.setDOUBLE_LENGTH(
            Integer.parseInt(
                properties.getProperty("DOUBLE_LENGTH", config.getDOUBLE_LENGTH() + "")));
        config.setINSERT_DATATYPE_PROPORTION(
            properties.getProperty(
                "INSERT_DATATYPE_PROPORTION", config.getINSERT_DATATYPE_PROPORTION()));
        config.setVARIANT_DATATYPE_PROPORTION(
            properties.getProperty(
                "VARIANT_DATATYPE_PROPORTION", config.getVARIANT_DATATYPE_PROPORTION()));
        config.setCOMPRESSOR(properties.getProperty("COMPRESSOR", config.getCOMPRESSOR()));
        config.setENCODING_BOOLEAN(
            properties.getProperty("ENCODING_BOOLEAN", config.getENCODING_BOOLEAN()));
        config.setENCODING_INT32(
            properties.getProperty("ENCODING_INT32", config.getENCODING_INT32()));
        config.setENCODING_INT64(
            properties.getProperty("ENCODING_INT64", config.getENCODING_INT64()));
        config.setENCODING_FLOAT(
            properties.getProperty("ENCODING_FLOAT", config.getENCODING_FLOAT()));
        config.setENCODING_DOUBLE(
            properties.getProperty("ENCODING_DOUBLE", config.getENCODING_DOUBLE()));
        config.setENCODING_TEXT(properties.getProperty("ENCODING_TEXT", config.getENCODING_TEXT()));
        config.setENCODING_STRING(
            properties.getProperty("ENCODING_STRING", config.getENCODING_STRING()));
        config.setENCODING_BLOB(properties.getProperty("ENCODING_BLOB", config.getENCODING_BLOB()));
        config.setENCODING_TIMESTAMP(
            properties.getProperty("ENCODING_TIMESTAMP", config.getENCODING_TIMESTAMP()));
        config.setENCODING_DATE(properties.getProperty("ENCODING_DATE", config.getENCODING_DATE()));

        config.setFILE_PATH(properties.getProperty("FILE_PATH", config.getFILE_PATH()));
        config.setBIG_BATCH_SIZE(
            Integer.parseInt(
                properties.getProperty("BIG_BATCH_SIZE", config.getBIG_BATCH_SIZE() + "")));

        config.setDEVICE_NUMBER(
            Integer.parseInt(
                properties.getProperty("DEVICE_NUMBER", config.getDEVICE_NUMBER() + "")));
        config.setREAL_INSERT_RATE(
            Double.parseDouble(
                properties.getProperty("REAL_INSERT_RATE", config.getREAL_INSERT_RATE() + "")));
        if (config.getREAL_INSERT_RATE() <= 0 || config.getREAL_INSERT_RATE() > 1) {
          config.setREAL_INSERT_RATE(1);
          LOGGER.error(
              "Invalid parameter REAL_INSERT_RATE: {}, whose value range should be (0, "
                  + "1], using default value 1.0",
              config.getREAL_INSERT_RATE());
        }
        config.setSENSOR_NUMBER(
            Integer.parseInt(
                properties.getProperty("SENSOR_NUMBER", config.getSENSOR_NUMBER() + "")));
        config.setIS_SENSOR_TS_ALIGNMENT(
            Boolean.parseBoolean(
                properties.getProperty(
                    "IS_SENSOR_TS_ALIGNMENT", config.isIS_SENSOR_TS_ALIGNMENT() + "")));
        if (!config.isIS_SENSOR_TS_ALIGNMENT()) {
          config.setTS_ALIGNMENT_RATIO(
              Double.parseDouble(
                  properties.getProperty(
                      "TS_ALIGNMENT_RATIO", config.getTS_ALIGNMENT_RATIO() + "")));
        }
        config.setNULL_RATIO(
            Double.parseDouble(properties.getProperty("NULL_RATIO", config.getNULL_RATIO() + "")));
        config.setIS_CLIENT_BIND(
            Boolean.parseBoolean(
                properties.getProperty("IS_CLIENT_BIND", config.isIS_CLIENT_BIND() + "")));

        String schemaClientNumber = properties.getProperty("SCHEMA_CLIENT_NUMBER");
        if (schemaClientNumber == null || schemaClientNumber.isEmpty()) {
          schemaClientNumber =
              properties.getProperty("CLIENT_NUMBER", config.getSCHEMA_CLIENT_NUMBER() + "");
        }
        config.setSCHEMA_CLIENT_NUMBER(Integer.parseInt(schemaClientNumber));

        String dataClientNumber = properties.getProperty("DATA_CLIENT_NUMBER");
        if (dataClientNumber == null || dataClientNumber.isEmpty()) {
          dataClientNumber =
              properties.getProperty("CLIENT_NUMBER", config.getDATA_CLIENT_NUMBER() + "");
        }
        config.setDATA_CLIENT_NUMBER(Integer.parseInt(dataClientNumber));

        config.setIoTDB_TABLE_NAME_PREFIX(
            properties.getProperty("IoTDB_TABLE_NAME_PREFIX", config.getIoTDB_TABLE_NAME_PREFIX()));
        config.setGROUP_NAME_PREFIX(
            properties.getProperty("GROUP_NAME_PREFIX", config.getGROUP_NAME_PREFIX()));
        config.setDEVICE_NAME_PREFIX(
            properties.getProperty("DEVICE_NAME_PREFIX", config.getDEVICE_NAME_PREFIX()));
        config.setSENSOR_NAME_PREFIX(
            properties.getProperty("SENSOR_NAME_PREFIX", config.getSENSOR_NAME_PREFIX()));
        config.setTAG_NUMBER(
            Integer.parseInt(properties.getProperty("TAG_NUMBER", config.getTAG_NUMBER() + "")));
        config.setTAG_KEY_PREFIX(
            properties.getProperty("TAG_KEY_PREFIX", config.getTAG_KEY_PREFIX()));
        config.setTAG_VALUE_PREFIX(
            properties.getProperty("TAG_VALUE_PREFIX", config.getTAG_VALUE_PREFIX()));
        config.setTAG_VALUE_CARDINALITY(
            Arrays.stream(
                    properties
                        .getProperty(
                            "TAG_VALUE_CARDINALITY",
                            config.getTAG_VALUE_CARDINALITY().stream()
                                .map(Object::toString)
                                .collect(Collectors.joining(",")))
                        .split(","))
                .filter(s -> !s.isEmpty())
                .mapToInt(Integer::parseInt)
                .boxed()
                .collect(Collectors.toList()));
        config.setBENCHMARK_CLUSTER(
            Boolean.parseBoolean(
                properties.getProperty("BENCHMARK_CLUSTER", config.isBENCHMARK_CLUSTER() + "")));
        if (config.isBENCHMARK_CLUSTER()) {
          config.setBENCHMARK_INDEX(
              Integer.parseInt(
                  properties.getProperty("BENCHMARK_INDEX", config.getBENCHMARK_INDEX() + "")));
          config.setFIRST_DEVICE_INDEX(config.getBENCHMARK_INDEX() * config.getDEVICE_NUMBER());
        } else {
          config.setFIRST_DEVICE_INDEX(0);
        }
        config.setLINE_RATIO(
            Double.parseDouble(properties.getProperty("LINE_RATIO", config.getLINE_RATIO() + "")));
        config.setSIN_RATIO(
            Double.parseDouble(properties.getProperty("SIN_RATIO", config.getSIN_RATIO() + "")));
        config.setSQUARE_RATIO(
            Double.parseDouble(
                properties.getProperty("SQUARE_RATIO", config.getSQUARE_RATIO() + "")));
        config.setRANDOM_RATIO(
            Double.parseDouble(
                properties.getProperty("RANDOM_RATIO", config.getRANDOM_RATIO() + "")));
        config.setCONSTANT_RATIO(
            Double.parseDouble(
                properties.getProperty("CONSTANT_RATIO", config.getCONSTANT_RATIO() + "")));
        config.setDATA_SEED(
            Long.parseLong(properties.getProperty("DATA_SEED", config.getDATA_SEED() + "")));

        config.setENABLE_THRIFT_COMPRESSION(
            Boolean.parseBoolean(
                properties.getProperty(
                    "ENABLE_THRIFT_COMPRESSION", config.isENABLE_THRIFT_COMPRESSION() + "")));
        config.setIOTDB_THRIFT_MAX_FRAME_SIZE(
            Integer.parseInt(
                properties.getProperty(
                    "IOTDB_THRIFT_MAX_FRAME_SIZE", config.getIOTDB_THRIFT_MAX_FRAME_SIZE() + "")));
        config.setENABLE_IOTDB_RPC_COMPRESSION(
            Boolean.parseBoolean(
                properties.getProperty(
                    "ENABLE_IOTDB_RPC_COMPRESSION", config.isENABLE_IOTDB_RPC_COMPRESSION() + "")));
        config.setSG_STRATEGY(properties.getProperty("SG_STRATEGY", config.getSG_STRATEGY()));
        config.setGROUP_NUMBER(
            Integer.parseInt(
                properties.getProperty("GROUP_NUMBER", config.getGROUP_NUMBER() + "")));
        config.setIoTDB_TABLE_NUMBER(
            Integer.parseInt(
                properties.getProperty("IoTDB_TABLE_NUMBER", config.getIoTDB_TABLE_NUMBER() + "")));
        config.setTABLE_TIME_COLUMN(
            properties.getProperty("TABLE_TIME_COLUMN", config.getTABLE_TIME_COLUMN()));
        config.setIoTDB_TABLE_WRITABLE_VIEW(
            Boolean.parseBoolean(
                properties.getProperty(
                    "IoTDB_TABLE_WRITABLE_VIEW",
                    String.valueOf(config.isIoTDB_TABLE_WRITABLE_VIEW()))));

        config.setIOTDB_SESSION_POOL_SIZE(
            Integer.parseInt(
                properties.getProperty(
                    "IOTDB_SESSION_POOL_SIZE", config.getIOTDB_SESSION_POOL_SIZE() + "")));
        config.setTEMPLATE(
            Boolean.parseBoolean(
                properties.getProperty("TEMPLATE", String.valueOf(config.isTEMPLATE()))));
        config.setTEMPLATE_NAME(
            properties.getProperty("TEMPLATE_NAME", String.valueOf(config.getTEMPLATE_NAME())));
        config.setVECTOR(
            Boolean.parseBoolean(
                properties.getProperty("VECTOR", String.valueOf(config.isVECTOR()))));
        config.setIOTDB_USE_DEBUG(
            Boolean.parseBoolean(
                properties.getProperty(
                    "IOTDB_USE_DEBUG", String.valueOf(config.isIOTDB_USE_DEBUG()))));
        config.setIOTDB_USE_DEBUG_RATIO(
            Double.parseDouble(
                properties.getProperty(
                    "IOTDB_USE_DEBUG_RATIO", String.valueOf(config.getIOTDB_USE_DEBUG_RATIO()))));
        config.setENABLE_AUTO_FETCH(
            Boolean.parseBoolean(
                properties.getProperty(
                    "ENABLE_AUTO_FETCH", String.valueOf(config.isENABLE_AUTO_FETCH()))));
        config.setHTTP_CLIENT_POOL_SIZE(
            Integer.parseInt(
                properties.getProperty(
                    "HTTP_CLIENT_POOL_SIZE", String.valueOf(config.getHTTP_CLIENT_POOL_SIZE()))));

        config.setUSE_SSL(
            Boolean.parseBoolean(
                properties.getProperty("USE_SSL", String.valueOf(config.isUSE_SSL()))));

        config.setTRUST_STORE_PATH(
            properties.getProperty(
                "TRUST_STORE_PATH", String.valueOf(config.getTRUST_STORE_PATH())));

        config.setTRUST_STORE_PWD(
            properties.getProperty("TRUST_STORE_PWD", String.valueOf(config.getTRUST_STORE_PWD())));

        config.setKEY_STORE_PATH(
            properties.getProperty("KEY_STORE_PATH", String.valueOf(config.getKEY_STORE_PATH())));

        config.setKEY_STORE_PWD(
            properties.getProperty("KEY_STORE_PWD", String.valueOf(config.getKEY_STORE_PWD())));

        config.setSSL_PROTOCOL(
            properties.getProperty("SSL_PROTOCOL", String.valueOf(config.getSSL_PROTOCOL())));

        config.setCOMPRESSION(properties.getProperty("COMPRESSION", "NONE"));
        config.setTIMESCALEDB_REPLICATION_FACTOR(
            Integer.parseInt(
                properties.getProperty(
                    "TIMESCALEDB_REPLICATION_FACTOR",
                    config.getTIMESCALEDB_REPLICATION_FACTOR() + "")));
        config.setTDENGINE_WAL_LEVEL(
            Integer.parseInt(
                properties.getProperty("TDENGINE_WAL_LEVEL", config.getTDENGINE_WAL_LEVEL() + "")));
        config.setTDENGINE_REPLICA(
            Integer.parseInt(
                properties.getProperty("TDENGINE_REPLICA", config.getTDENGINE_REPLICA() + "")));
        config.setINFLUXDB_ORG(
            properties.getProperty("INFLUXDB_ORG", String.valueOf(config.getINFLUXDB_ORG())));
        config.setCNOSDB_SHARD_NUMBER(
            Integer.parseInt(
                properties.getProperty(
                    "CNOSDB_SHARD_NUMBER", config.getCNOSDB_SHARD_NUMBER() + "")));
        config.setDOLPHINDB_DEVICE_HASH_BUCKETS(
            Integer.parseInt(
                properties.getProperty(
                    "DOLPHINDB_DEVICE_HASH_BUCKETS",
                    config.getDOLPHINDB_DEVICE_HASH_BUCKETS() + "")));
        config.setOP_MIN_INTERVAL(
            Long.parseLong(
                properties.getProperty("OP_MIN_INTERVAL", config.getOP_MIN_INTERVAL() + "")));
        if (config.getOP_MIN_INTERVAL() == -1L) {
          config.setOP_MIN_INTERVAL(config.getPOINT_STEP());
        }
        config.setOP_MIN_INTERVAL_RANDOM(
            Boolean.parseBoolean(
                properties.getProperty(
                    "OP_MIN_INTERVAL_RANDOM", config.isOP_MIN_INTERVAL_RANDOM() + "")));
        config.setINTERVAL_BETWEEN_WRITE_BATCH(
            Long.parseLong(
                properties.getProperty(
                    "INTERVAL_BETWEEN_WRITE_BATCH",
                    config.getINTERVAL_BETWEEN_WRITE_BATCH() + "")));
        config.setWRITE_OPERATION_TIMEOUT_MS(
            Integer.parseInt(
                properties.getProperty(
                    "WRITE_OPERATION_TIMEOUT_MS", config.getWRITE_OPERATION_TIMEOUT_MS() + "")));
        config.setREAD_OPERATION_TIMEOUT_MS(
            Integer.parseInt(
                properties.getProperty(
                    "READ_OPERATION_TIMEOUT_MS", config.getREAD_OPERATION_TIMEOUT_MS() + "")));
        config.setBATCH_SIZE_PER_WRITE(
            Integer.parseInt(
                properties.getProperty(
                    "BATCH_SIZE_PER_WRITE", config.getBATCH_SIZE_PER_WRITE() + "")));
        config.setDEVICE_NUM_PER_WRITE(
            Integer.parseInt(
                properties.getProperty(
                    "DEVICE_NUM_PER_WRITE", config.getDEVICE_NUM_PER_WRITE() + "")));

        config.setCREATE_SCHEMA(
            Boolean.parseBoolean(
                properties.getProperty("CREATE_SCHEMA", config.isCREATE_SCHEMA() + "")));
        config.setSTART_TIME(properties.getProperty("START_TIME", config.getSTART_TIME()));
        config.setIS_COPY_MODE(
            Boolean.parseBoolean(
                properties.getProperty("IS_COPY_MODE", config.isIS_COPY_MODE() + "")));
        config.setIS_ADD_ANOMALY(
            Boolean.parseBoolean(
                properties.getProperty("IS_ADD_ANOMALY", config.isIS_ADD_ANOMALY() + "")));
        config.setANOMALY_RATE(
            Double.parseDouble(
                properties.getProperty("ANOMALY_RATE", config.getANOMALY_RATE() + "")));
        config.setANOMALY_TIMES(
            Integer.parseInt(
                properties.getProperty("ANOMALY_TIMES", config.getANOMALY_TIMES() + "")));
        config.setIS_OUT_OF_ORDER(
            Boolean.parseBoolean(
                properties.getProperty("IS_OUT_OF_ORDER", config.isIS_OUT_OF_ORDER() + "")));
        config.setOUT_OF_ORDER_MODE(
            OutOfOrderMode.getOutOfOrderMode(
                properties.getProperty(
                    "OUT_OF_ORDER_MODE", config.getOUT_OF_ORDER_MODE().toString())));
        config.setOUT_OF_ORDER_RATIO(
            Double.parseDouble(
                properties.getProperty("OUT_OF_ORDER_RATIO", config.getOUT_OF_ORDER_RATIO() + "")));
        config.setIS_REGULAR_FREQUENCY(
            Boolean.parseBoolean(
                properties.getProperty(
                    "IS_REGULAR_FREQUENCY", config.isIS_REGULAR_FREQUENCY() + "")));

        config.setLAMBDA(
            Double.parseDouble(properties.getProperty("LAMBDA", config.getLAMBDA() + "")));
        config.setMAX_K(Integer.parseInt(properties.getProperty("MAX_K", config.getMAX_K() + "")));

        config.setIS_RECENT_QUERY(
            Boolean.parseBoolean(
                properties.getProperty("IS_RECENT_QUERY", config.isIS_RECENT_QUERY() + "")));
        config.setSTEP_SIZE(
            Long.parseLong(properties.getProperty("STEP_SIZE", config.getSTEP_SIZE() + "")));
        config.setOPERATION_PROPORTION(
            properties.getProperty("OPERATION_PROPORTION", config.getOPERATION_PROPORTION()));
        config.setENABLE_FIXED_QUERY(
            Boolean.parseBoolean(
                properties.getProperty("ENABLE_FIXED_QUERY", config.isENABLE_FIXED_QUERY() + "")));
        config.setQUERY_SENSOR_NUM(
            Integer.parseInt(
                properties.getProperty("QUERY_SENSOR_NUM", config.getQUERY_SENSOR_NUM() + "")));
        config.setQUERY_DEVICE_NUM(
            Integer.parseInt(
                properties.getProperty("QUERY_DEVICE_NUM", config.getQUERY_DEVICE_NUM() + "")));

        loadAndConvertAggregateFunction(properties);

        config.setQUERY_SET_OP_TYPE(
            checkQuerySetOperationType(
                (properties.getProperty("QUERY_SET_OP_TYPE", config.getQUERY_SET_OP_TYPE()))));

        config.setQUERY_SET_OP_NUM(
            Integer.parseInt(
                properties.getProperty("QUERY_SET_OP_NUM", config.getQUERY_SET_OP_NUM() + "")));

        config.setQUERY_INTERVAL(
            Long.parseLong(
                properties.getProperty("QUERY_INTERVAL", config.getQUERY_INTERVAL() + "")));
        config.setQUERY_LOWER_VALUE(
            Double.parseDouble(
                properties.getProperty("QUERY_LOWER_VALUE", config.getQUERY_LOWER_VALUE() + "")));
        config.setGROUP_BY_TIME_UNIT(
            Long.parseLong(
                properties.getProperty("GROUP_BY_TIME_UNIT", config.getGROUP_BY_TIME_UNIT() + "")));
        config.setQUERY_SEED(
            Long.parseLong(properties.getProperty("QUERY_SEED", config.getQUERY_SEED() + "")));
        config.setRESULT_ROW_LIMIT(
            Long.parseLong(
                properties.getProperty("RESULT_ROW_LIMIT", config.getRESULT_ROW_LIMIT() + "")));
        config.setALIGN_BY_DEVICE(
            Boolean.parseBoolean(
                properties.getProperty("ALIGN_BY_DEVICE", config.isALIGN_BY_DEVICE() + "")));

        config.setWORKLOAD_BUFFER_SIZE(
            Integer.parseInt(
                properties.getProperty(
                    "WORKLOAD_BUFFER_SIZE", config.getWORKLOAD_BUFFER_SIZE() + "")));
        config.setTEST_DATA_PERSISTENCE(properties.getProperty("TEST_DATA_PERSISTENCE", "None"));
        config.setRECORD_SPLIT(
            Boolean.parseBoolean(
                properties.getProperty("RECORD_SPLIT", config.isRECORD_SPLIT() + "")));
        config.setRECORD_SPLIT_MAX_LINE(
            Long.parseLong(
                properties.getProperty(
                    "RECORD_SPLIT_MAX_LINE", config.getRECORD_SPLIT_MAX_LINE() + "")));

        config.setMONITOR_INTERVAL(
            Integer.parseInt(
                properties.getProperty("MONITOR_INTERVAL", config.getMONITOR_INTERVAL() + "")));

        config.setIS_QUIET_MODE(
            Boolean.parseBoolean(
                properties.getProperty("IS_QUIET_MODE", config.isIS_QUIET_MODE() + "")));
        config.setLOG_PRINT_INTERVAL(
            Integer.parseInt(
                properties.getProperty("LOG_PRINT_INTERVAL", config.getLOG_PRINT_INTERVAL() + "")));
        config.setRESULT_PRINT_INTERVAL(
            Integer.parseInt(
                properties.getProperty(
                    "RESULT_PRINT_INTERVAL", config.getRESULT_PRINT_INTERVAL() + "")));

        config.setTEST_DATA_STORE_IP(
            properties.getProperty("TEST_DATA_STORE_IP", config.getTEST_DATA_STORE_IP()));
        config.setTEST_DATA_STORE_PORT(
            properties.getProperty("TEST_DATA_STORE_PORT", config.getTEST_DATA_STORE_PORT()));
        config.setTEST_DATA_STORE_DB(
            properties.getProperty("TEST_DATA_STORE_DB", config.getTEST_DATA_STORE_DB()));
        config.setTEST_DATA_STORE_USER(
            properties.getProperty("TEST_DATA_STORE_USER", config.getTEST_DATA_STORE_USER()));
        config.setTEST_DATA_STORE_PW(
            properties.getProperty("TEST_DATA_STORE_PW", config.getTEST_DATA_STORE_PW()));
        config.setTEST_DATA_WRITE_TIME_OUT(
            Integer.parseInt(
                properties.getProperty(
                    "TEST_DATA_WRITE_TIME_OUT", config.getTEST_DATA_WRITE_TIME_OUT() + "")));
        config.setTEST_DATA_MAX_CONNECTION(
            Integer.parseInt(
                properties.getProperty(
                    "TEST_DATA_MAX_CONNECTION", config.getTEST_DATA_MAX_CONNECTION() + "")));
        if (config.getTEST_DATA_PERSISTENCE().equals("CSV")) {
          config.setTEST_DATA_MAX_CONNECTION(1);
        }

        config.setREMARK(properties.getProperty("REMARK", config.getREMARK()));
        config.setMYSQL_REAL_INSERT_RATE(
            Double.parseDouble(
                properties.getProperty(
                    "MYSQL_REAL_INSERT_RATE", config.getMYSQL_REAL_INSERT_RATE() + "")));

        config.setMYSQL_REAL_INSERT_RATE(
            Double.parseDouble(
                properties.getProperty(
                    "MYSQL_REAL_INSERT_RATE", config.getMYSQL_REAL_INSERT_RATE() + "")));

        config.setCSV_OUTPUT(
            Boolean.parseBoolean(properties.getProperty("CSV_OUTPUT", config.isCSV_OUTPUT() + "")));

        config.setIS_RECORD_CURRENT_REALLY_TIME(
            Boolean.parseBoolean(
                properties.getProperty(
                    "IS_RECORD_CURRENT_REALLY_TIME",
                    config.isIS_RECORD_CURRENT_REALLY_TIME() + "")));
      } catch (IOException e) {
        LOGGER.error("Failed to load config file", e);
      }
      try {
        inputStream.close();
      } catch (IOException e) {
        LOGGER.error("Fail to close config file input stream", e);
      }
    } else {
      LOGGER.warn("{} No config file path, use default config", Constants.CONSOLE_PREFIX);
    }
  }

  private void loadAndConvertAggregateFunction(Properties properties) {
    String aggFun =
        properties.getProperty("QUERY_AGGREGATE_FUN", config.getQUERY_AGGREGATE_FUN()).trim();
    if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE) {
      aggFun = aggFun.toLowerCase(Locale.ROOT);
      aggFun =
          switch (aggFun) {
            case Constants.MAX_TIME -> Constants.LAST_BY;
            case Constants.MIN_TIME -> Constants.FIRST_BY;
            case Constants.MAX_VALUE -> Constants.MAX_AGG;
            case Constants.MIN_VALUE -> Constants.MIN_AGG;
            case Constants.FIRST_VALUE -> Constants.FIRST;
            case Constants.LAST_VALUE -> Constants.LAST;
            default -> aggFun;
          };
    }
    config.setQUERY_AGGREGATE_FUN(aggFun);
  }

  /** Check validation of config */
  boolean checkConfig() {
    boolean result = true;
    // Checking config according to mode
    switch (config.getBENCHMARK_WORK_MODE()) {
      case TEST_WITH_DEFAULT_PATH:
        if (config.isIS_CLIENT_BIND()
            && (config.getDEVICE_NUMBER() < config.getSCHEMA_CLIENT_NUMBER()
                || config.getDEVICE_NUMBER() < config.getDATA_CLIENT_NUMBER())) {
          LOGGER.error(
              "In client bind way, the number of schema client and data client should be less than the number of device");
          result = false;
        }
        if (!config.hasWrite()) {
          // no write
          checkQuery();
        } else {
          if (!config.isIS_DELETE_DATA()) {
            LOGGER.info("Benchmark not delete data before writing.");
          }
          if (!config.isCREATE_SCHEMA()) {
            LOGGER.info("Benchmark not create schema before writing.");
          }
        }
        if (config.isIS_DOUBLE_WRITE()) {
          DBConfig dbConfig = config.getDbConfig();
          DBConfig anotherConfig = config.getANOTHER_DBConfig();
          if (dbConfig.getDB_SWITCH() == DBSwitch.DB_INFLUX
              || anotherConfig.getDB_SWITCH() == DBSwitch.DB_INFLUX) {
            LOGGER.error("Double write not support influxdb v1.x");
            result = false;
          }
          if (config.isIS_COMPARISON() && config.isIS_POINT_COMPARISON()) {
            LOGGER.error(
                "Benchmark not support IS_COMPARISON and IS_POINT_COMPARISON, please only choose one");
            result = false;
            checkQuery();
          } else {
            if (config.isIS_COMPARISON()) {
              if (!config.hasQuery()) {
                LOGGER.warn(
                    "There is no query when doing comparison, so auto set IS_COMPARISON = false");
                config.setIS_COMPARISON(false);
              }
            }
            if (config.isIS_POINT_COMPARISON()) {
              if (config.getDEVICE_NUMBER() < config.getSCHEMA_CLIENT_NUMBER()
                  || config.getDEVICE_NUMBER() < config.getDATA_CLIENT_NUMBER()) {
                LOGGER.warn("There are too many client ( > device number)");
              }
            }
          }
          if (config.isIS_COMPARISON() || config.isIS_POINT_COMPARISON()) {
            result &= checkDatabaseVerification(dbConfig);
            result &= checkDatabaseVerification(anotherConfig);
            checkQuery();
          }
        } else {
          if (config.isIS_COMPARISON() || config.isIS_POINT_COMPARISON()) {
            LOGGER.warn(
                "There are ONLY 1 database, not support IS_COMPARISON and IS_POINT_COMPARISON");
            config.setIS_COMPARISON(false);
            config.setIS_POINT_COMPARISON(false);
          }
        }
        break;
      case VERIFICATION_QUERY:
        result &= checkDatabaseVerification(config.getDbConfig());
        if (config.isIS_DOUBLE_WRITE()) {
          result &= checkDatabaseVerification(config.getANOTHER_DBConfig());
        }
        break;
      default:
        break;
    }
    if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE
        && config.getDbConfig().getDB_SWITCH().getType() == DBType.IoTDB
        && config.getDbConfig().getDB_SWITCH().getInsertMode() != INSERT_USE_SESSION_TABLET
        && config.getDbConfig().getDB_SWITCH().getInsertMode() != INSERT_USE_REST) {
      LOGGER.error(
          "The iotdb table model only supports INSERT_USE_SESSION_TABLET and INSERT_USE_REST! Please modify DB_SWITCH in the configuration file.");
      result = false;
    }
    if (config.getNULL_RATIO() != 0) {
      result &= checkNullRatio();
    }
    // TODO Not supported TIME_DURATION、MAX_BY、MIN_BY. iotdb will report errors for these three
    // types of aggFun.
    if (Constants.MAX_BY.equalsIgnoreCase(config.getQUERY_AGGREGATE_FUN())
        || Constants.MIN_BY.equalsIgnoreCase(config.getQUERY_AGGREGATE_FUN())) {
      LOGGER.error("MAX_BY or MIN_BY not yet supported !");
      result = false;
    }
    if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE
        && Constants.TIME_DURATION.equalsIgnoreCase(config.getQUERY_AGGREGATE_FUN())) {
      LOGGER.error("TIME_DURATION not yet supported !");
      result = false;
    }
    result &= checkInsertDataTypeProportion(config);
    result &= checkOperationProportion();
    if (config.getSCHEMA_CLIENT_NUMBER() == 0 || config.getDATA_CLIENT_NUMBER() == 0) {
      LOGGER.error("Client number can't be zero");
      result = false;
    }
    result &= checkDatabaseTableDeviceRelationship();
    if (result) {
      result = checkWorkloadSizes(config);
    }
    result &= checkTag();
    if (config.getIOTDB_THRIFT_MAX_FRAME_SIZE() <= 0) {
      LOGGER.error("IOTDB_THRIFT_MAX_FRAME_SIZE must be greater than 0");
      result = false;
    }
    if (!commonlyUseDB()) {
      if (config.isALIGN_BY_DEVICE()) {
        result = false;
        LOGGER.error("ALIGN_BY_DEVICE is not supported for this database");
      }
      if (config.getRESULT_ROW_LIMIT() >= 0) {
        result = false;
        LOGGER.error("RESULT_ROW_LIMIT is not supported for this database");
      }
    }
    return result;
  }

  /**
   * Check whether the configuration supports sparse matrix write (NULL_RATIO > 0).
   *
   * <p>NULL_RATIO is only supported for:
   *
   * <ul>
   *   <li>IoTDB-1.3 and IoTDB-2.0 switches (DBType.IoTDB && DBVersion.IOTDB_130 / IOTDB_200), whose
   *       modules handle null values in their write path
   *   <li>the INSERT_USE_SESSION_TABLET and INSERT_USE_JDBC insert modes
   *   <li>work modes other than verificationWriteMode / verificationQueryMode
   * </ul>
   */
  private boolean checkNullRatio() {
    boolean result = true;
    double nullRatio = config.getNULL_RATIO();
    if (!(nullRatio >= 0 && nullRatio <= 1)) {
      LOGGER.error(
          "Invalid parameter NULL_RATIO: {}, whose value range should be [0, 1]", nullRatio);
      result = false;
    }
    BenchmarkMode workMode = config.getBENCHMARK_WORK_MODE();
    if (workMode == BenchmarkMode.VERIFICATION_WRITE
        || workMode == BenchmarkMode.VERIFICATION_QUERY) {
      LOGGER.error(
          "NULL_RATIO is not supported in {} mode. Please use testWithDefaultPath.", workMode);
      result = false;
    }
    if (!checkNullRatioDbSwitch(config.getDbConfig().getDB_SWITCH(), "DB_SWITCH")) {
      result = false;
    }
    if (config.isIS_DOUBLE_WRITE()) {
      if (!checkNullRatioDbSwitch(
          config.getANOTHER_DBConfig().getDB_SWITCH(), "ANOTHER_DB_SWITCH")) {
        result = false;
      }
    }
    return result;
  }

  /**
   * NULL_RATIO is supported for IoTDB-1.3 and IoTDB-2.0 with the SESSION_BY_TABLET or JDBC insert
   * modes (the only write paths with null support in those modules).
   */
  private boolean checkNullRatioDbSwitch(DBSwitch dbSwitch, String configKey) {
    if (dbSwitch.getType() != DBType.IoTDB
        || (dbSwitch.getVersion() != DBVersion.IOTDB_200
            && dbSwitch.getVersion() != DBVersion.IOTDB_130)) {
      LOGGER.error(
          "NULL_RATIO is only supported for IoTDB-1.3 and IoTDB-2.0, but {} is {}. Please set {} to an IoTDB-130 or IoTDB-200 switch.",
          configKey,
          dbSwitch,
          configKey);
      return false;
    }
    if (dbSwitch.getInsertMode() != INSERT_USE_SESSION_TABLET
        && dbSwitch.getInsertMode() != INSERT_USE_JDBC) {
      LOGGER.error(
          "NULL_RATIO only supports INSERT_USE_SESSION_TABLET and INSERT_USE_JDBC, but the insert mode of {} {} is {}. Please modify {}.",
          configKey,
          dbSwitch,
          dbSwitch.getInsertMode(),
          configKey);
      return false;
    }
    return true;
  }

  /***
   * 表模型支持集合操作, 树模型不支持
   */
  private String checkQuerySetOperationType(String inputSetOperationType) {
    String setOperationTypeLowerCase = inputSetOperationType.toLowerCase();
    switch (setOperationTypeLowerCase) {
      case Constants.UNION:
      case Constants.UNION_DISTINCT:
      case Constants.UNION_ALL:
      case Constants.INTERSECT:
      case Constants.INTERSECT_DISTINCT:
      case Constants.INTERSECT_ALL:
      case Constants.EXCEPT:
      case Constants.EXCEPT_DISTINCT:
      case Constants.EXCEPT_ALL:
        return setOperationTypeLowerCase;

      default:
        throw new IllegalArgumentException(
            "Unsupported set operation: "
                + inputSetOperationType
                + ". Supported operations are: union, union distinct, union all, intersect, intersect distinct, "
                + "intersect all, except, except distinct, except all");
    }
  }

  private boolean commonlyUseDB() {
    DBType dbType = config.getDbConfig().getDB_SWITCH().getType();
    DBVersion dbVersion = config.getDbConfig().getDB_SWITCH().getVersion();
    return Objects.equals(dbVersion, DBVersion.IOTDB_110)
        || Objects.equals(dbVersion, DBVersion.TDengine_3)
        || (Objects.equals(dbType, DBType.InfluxDB) && dbVersion == null);
  }

  private boolean checkOperationProportion() {
    int proportionLen = config.getOPERATION_PROPORTION_LEN();
    String[] op = config.getOPERATION_PROPORTION().split(":");
    if (op.length > proportionLen) {
      LOGGER.error(
          "OPERATION_PROPORTION has {} values, but only {} operations are supported",
          op.length,
          proportionLen);
      return false;
    }
    // fewer values than supported operations: pad with 0 to keep the historical behavior
    StringBuilder proportion = new StringBuilder(config.getOPERATION_PROPORTION());
    for (int i = op.length; i < proportionLen; i++) {
      proportion.append(":0");
    }
    config.setOPERATION_PROPORTION(proportion.toString());
    op = config.getOPERATION_PROPORTION().split(":");
    int minOps = 0;
    for (String s : op) {
      if (Double.parseDouble(s) > 1e-7) {
        minOps++;
      }
    }
    if (config.getLOOP() != 0 && minOps > config.getLOOP()) {
      LOGGER.error("Loop is too small that can't meet the need of OPERATION_PROPORTION");
      return false;
    }
    return true;
  }

  private boolean checkDatabaseTableDeviceRelationship() {
    if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE) {
      if (config.getIoTDB_TABLE_NUMBER() % config.getGROUP_NUMBER() != 0
          || config.getDEVICE_NUMBER() % config.getIoTDB_TABLE_NUMBER() != 0) {
        LOGGER.warn(
            "Please follow this rule to adjust the parameters: \n 1.The table number must be an integer multiple of the group number.\n 2.The device number must be an integer multiple of the table number. ");
        return false;
      }
    } else {
      config.setIoTDB_TABLE_NUMBER(config.getGROUP_NUMBER());
      if (config.getGROUP_NUMBER() > config.getDEVICE_NUMBER()) {
        LOGGER.warn(
            "Please follow this rule to adjust the parameters: device number >= database number. Otherwise, the total number of databases created is equal to the number of devices");
        return false;
      }
    }
    return true;
  }

  static boolean checkWorkloadSizes(Config config) {
    boolean checkQueries =
        config.getBENCHMARK_WORK_MODE() == BenchmarkMode.TEST_WITH_DEFAULT_PATH
            && config.hasQuery();
    try {
      if (checkQueries) {
        config.checkQuerySchemaParams();
      }
      Map<Integer, Integer> tableSizes = Map.of();
      if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE
          && config.getDEVICE_NUM_PER_WRITE() > 1) {
        tableSizes = CommonAlgorithms.devicesPerTable(config);
      }
      if (!checkDeviceNumPerWrite(config, tableSizes)) {
        return false;
      }
      if (checkQueries && config.getDbConfig().getDB_SWITCH().getType() == DBType.IoTDB) {
        return checkQueryFeasibility(config, tableSizes);
      }
      return true;
    } catch (WorkloadException e) {
      LOGGER.error(e.getMessage());
      return false;
    }
  }

  /** Necessary conditions only. No device/column combinations are searched at startup. */
  private static boolean checkQueryFeasibility(Config config, Map<Integer, Integer> tableSizes)
      throws WorkloadException {
    String[] weights = config.getOPERATION_PROPORTION().split(":");
    List<Operation> operations = Operation.getNormalOperation();
    EnumSet<VariantQueryFilter> checked = EnumSet.noneOf(VariantQueryFilter.class);
    int[] columns = config.sensorTypeCounts();
    int variants = columns[SensorType.VARIANT.ordinal()];
    for (int index = 1; index < weights.length; index++) {
      if (Double.parseDouble(weights[index]) <= 0) {
        continue;
      }
      Operation op = operations.get(index);
      VariantQueryFilter filter =
          VariantQueryFilter.forOperation(op, config.getQUERY_AGGREGATE_FUN());
      if (filter == VariantQueryFilter.ANY || !checked.add(filter)) {
        continue;
      }
      int ordinary = 0;
      for (SensorType type : SensorType.values()) {
        if (filter.allowsOrdinary(type)) {
          ordinary += columns[type.ordinal()];
        }
      }
      int required = config.getQUERY_SENSOR_NUM();
      if (ordinary + variants >= required) {
        if (ordinary >= required || !filter.requiresDeviceTypes()) {
          continue;
        }
        if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE && tableSizes.isEmpty()) {
          tableSizes = CommonAlgorithms.devicesPerTable(config);
        }
        if (hasCompatibleDevices(config, tableSizes, filter)) {
          continue;
        }
      }
      LOGGER.error(
          "{} cannot select QUERY_SENSOR_NUM={} columns for QUERY_DEVICE_NUM={} devices "
              + "with QUERY_AGGREGATE_FUN={}. {} ordinary columns qualify and {} VARIANT columns are configured. "
              + "Check INSERT_DATATYPE_PROPORTION and VARIANT_DATATYPE_PROPORTION.",
          op,
          required,
          config.getQUERY_DEVICE_NUM(),
          config.getQUERY_AGGREGATE_FUN(),
          ordinary,
          variants);
      return false;
    }
    return true;
  }

  private static boolean hasCompatibleDevices(
      Config config, Map<Integer, Integer> tableSizes, VariantQueryFilter filter) {
    double[] weights = config.getVariantWeights();
    SQLDialect dialect = config.getIoTDB_DIALECT_MODE();
    if (dialect == SQLDialect.TREE) {
      return filter.largestGroup(
              VariantColumn.deviceCounts(config.getDEVICE_NUMBER(), weights), dialect)
          >= config.getQUERY_DEVICE_NUM();
    }
    // Hash assignment may produce different table sizes. A single viable table is sufficient.
    return tableSizes.values().stream()
        .distinct()
        .anyMatch(
            size ->
                size > 0
                    && filter.largestGroup(VariantColumn.deviceCounts(size, weights), dialect)
                        >= Math.min(size, config.getQUERY_DEVICE_NUM()));
  }

  private static boolean checkDeviceNumPerWrite(Config config, Map<Integer, Integer> tableSizes) {
    final int dnw = config.getDEVICE_NUM_PER_WRITE();
    if (dnw <= 0) {
      LOGGER.error("DEVICE_NUM_PER_WRITE must be greater than 0");
      return false;
    }
    // tableMode: each client must be bound to a single database to avoid frequent database
    // switching
    if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE
        && config.hasWrite()
        && config.getDATA_CLIENT_NUMBER() % config.getGROUP_NUMBER() != 0) {
      LOGGER.error(
          "TableMode must ensure that a client only writes to one database.\n"
              + "please make DATA_CLIENT_NUMBER % GROUP_NUMBER == 0");
      return false;
    }
    if (dnw == 1) {
      return true;
    }
    DBType dbType = config.getDbConfig().getDB_SWITCH().getType();
    if (dbType != DBType.IoTDB && dbType != DBType.DolphinDB) {
      LOGGER.error("DEVICE_NUM_PER_WRITE is only supported in IoTDB or DolphinDB");
      return false;
    }
    if (dbType == DBType.IoTDB
        && config.getIoTDB_DIALECT_MODE() == SQLDialect.TREE
        && config.getDbConfig().getDB_SWITCH().getInsertMode() != INSERT_USE_SESSION_RECORDS
        && config.getDbConfig().getDB_SWITCH() != DBSwitch.DB_IOT_200_SESSION_BY_TABLET) {
      LOGGER.error("The combination of DEVICE_NUM_PER_WRITE and insert-mode is not supported");
      return false;
    }
    for (int deviceNumPerClient :
        CommonAlgorithms.distributeDevicesToClients(
                config.getDEVICE_NUMBER(), config.getDATA_CLIENT_NUMBER())
            .values()) {
      if (deviceNumPerClient % dnw != 0) {
        LOGGER.error(
            "Some clients will be allocated {} devices, which are not divisible by parameter DEVICE_NUM_PER_WRITE {}.\n"
                + "To solve this problem, please make DEVICE_NUMBER % DATA_CLIENT_NUMBER == 0, and (DEVICE_NUMBER / DATA_CLIENT_NUMBER) % DEVICE_NUM_PER_WRITE == 0.",
            deviceNumPerClient, dnw);
        return false;
      }
    }
    for (Map.Entry<Integer, Integer> entry : tableSizes.entrySet()) {
      if (entry.getValue() % dnw != 0) {
        LOGGER.error(
            "Table {} has {} devices with SG_STRATEGY={}. Each table's device count must be divisible by DEVICE_NUM_PER_WRITE={}.",
            entry.getKey(),
            entry.getValue(),
            config.getSG_STRATEGY(),
            dnw);
        return false;
      }
    }
    if (!config.isIS_SENSOR_TS_ALIGNMENT()) {
      LOGGER.error("When DEVICE_NUM_PER_WRITE > 1, IS_SENSOR_TS_ALIGNMENT must be true");
      return false;
    }
    return true;
  }

  private boolean checkTag() {
    if (config.getTAG_NUMBER() != config.getTAG_VALUE_CARDINALITY().size()) {
      LOGGER.error(
          "TAG_NUMBER must be equal to TAG_VALUE_CARDINALITY's size. Currently, "
              + "TAG_NUMBER = {}, TAG_VALUE_CARDINALITY = {}.",
          config.getTAG_NUMBER(),
          config.getTAG_VALUE_CARDINALITY().size());
      return false;
    }
    return true;
  }

  private void checkQuery() {
    if (config.isIS_DELETE_DATA()) {
      LOGGER.warn("Benchmark is doing query, no need to delete data.");
      config.setIS_DELETE_DATA(false);
    }
    if (config.isCREATE_SCHEMA()) {
      LOGGER.warn("Benchmark is doing query, no need to create schema.");
      config.setCREATE_SCHEMA(false);
    }
    if (config.isIS_RECENT_QUERY()) {
      LOGGER.warn("Benchmark is only doing query, can not do recent query.");
      config.setIS_RECENT_QUERY(false);
    }
  }

  /**
   * Check whether database support verification
   *
   * @param dbConfig
   * @return
   */
  private boolean checkDatabaseVerification(DBConfig dbConfig) {
    boolean result = false;
    if (dbConfig.getDB_SWITCH().getType() == DBType.IoTDB) {
      // support after iotdb 1.0
      if (dbConfig.getDB_SWITCH().getVersion() == DBVersion.IOTDB_200
          || dbConfig.getDB_SWITCH().getVersion() == DBVersion.IOTDB_130
          || dbConfig.getDB_SWITCH().getVersion() == DBVersion.IOTDB_110
          || dbConfig.getDB_SWITCH().getVersion() == DBVersion.IOTDB_100) {
        result = true;
      }
    } else if (dbConfig.getDB_SWITCH().getType() == DBType.InfluxDB) {
      // support influxdb 1.x
      if (dbConfig.getDB_SWITCH().getVersion() == null) {
        result = true;
      }
    } else if (dbConfig.getDB_SWITCH() == DBSwitch.DB_TIMESCALE) {
      // support timescaledb
      result = true;
    } else if (dbConfig.getDB_SWITCH() == DBSwitch.DB_CNOS) {
      result = true;
    }
    if (!result) {
      LOGGER.error(
          "Verification only support between iotdb v1.0 and newer version, timescaledb and influxdb 1.x");
    }
    return result;
  }

  static boolean checkInsertDataTypeProportion(Config config) {
    double[] weights;
    double[] variantWeights;
    try {
      weights =
          Config.parseWeights(
              "INSERT_DATATYPE_PROPORTION",
              config.getINSERT_DATATYPE_PROPORTION(),
              config.getTypeNumber());
      variantWeights = config.getVariantWeights();
    } catch (IllegalArgumentException e) {
      LOGGER.error(e.getMessage());
      return false;
    }
    DBType dbType = config.getDbConfig().getDB_SWITCH().getType();
    if (dbType != DBType.IoTDB && dbType != DBType.DoubleIoTDB && dbType != DBType.DolphinDB) {
      for (int i = SensorType.BLOB.ordinal(); i < weights.length; i++) {
        if (weights[i] > 0) {
          LOGGER.error(
              "INSERT_DATATYPE_PROPORTION: {} does not support {}", dbType, SensorType.getType(i));
          return false;
        }
      }
    }
    if (weights[SensorType.VARIANT.ordinal()] > 0) {
      if (config.getBENCHMARK_WORK_MODE() != BenchmarkMode.TEST_WITH_DEFAULT_PATH
          || !supportsVariant(config.getIoTDB_DIALECT_MODE(), config.getDbConfig().getDB_SWITCH())
          || (config.isIS_DOUBLE_WRITE()
              && !supportsVariant(
                  config.getIoTDB_DIALECT_MODE(), config.getANOTHER_DBConfig().getDB_SWITCH()))) {
        LOGGER.error(
            "VARIANT requires testWithDefaultPath and IoTDB-200 Session writes (table model: SESSION_BY_TABLET only)");
        return false;
      }
      if (config.getIoTDB_DIALECT_MODE() == SQLDialect.TREE) {
        if (config.isTEMPLATE()) {
          LOGGER.error("VARIANT requires TEMPLATE=false in the tree model");
          return false;
        }
        if (variantWeights[SensorType.OBJECT.ordinal()] > 0) {
          LOGGER.error("The tree model does not support OBJECT in VARIANT_DATATYPE_PROPORTION");
          return false;
        }
      }
      LOGGER.info("VARIANT_DATATYPE_PROPORTION={}", config.getVARIANT_DATATYPE_PROPORTION());
    }
    LOGGER.info(
        "Init SensorTypes: {} = {}",
        Arrays.toString(SensorType.values()),
        config.getINSERT_DATATYPE_PROPORTION());
    return true;
  }

  private static boolean supportsVariant(SQLDialect dialect, DBSwitch dbSwitch) {
    return dbSwitch == DBSwitch.DB_IOT_200_SESSION_BY_TABLET
        || (dialect == SQLDialect.TREE
            && (dbSwitch == DBSwitch.DB_IOT_200_SESSION_BY_RECORD
                || dbSwitch == DBSwitch.DB_IOT_200_SESSION_BY_RECORDS));
  }

  /**
   * Compare whether each field of the two objects is the same. This function is not used in the
   * normal operation of the benchmark， but is used when adding parameters or when the default
   * values of parameters change. If config.properties is empty, the Config object should remain
   * consistent before and after loadprops(). You can temporarily add the following code to
   * ConfigDescriptor's constructor to check this. config = new Config(); loadProps(); Config
   * anotherConfig = new Config(); compareInstanceFields(config, anotherConfig); If some fields are
   * different, you will see read prompts in the command line.
   *
   * @param obj1 first object you want to compare
   * @param obj2 second object you want to compare
   * @return whether they are same
   */
  private static boolean compareInstanceFields(Object obj1, Object obj2) {
    // ANSI escape codes
    final String ANSI_RESET = "\u001B[0m";
    final String ANSI_RED = "\u001B[31m";
    if (obj1 == null || obj2 == null) {
      return false;
    }
    if (obj1.getClass() != obj2.getClass()) {
      return false;
    }
    Class<?> clazz = obj1.getClass();
    boolean result = true;
    for (Field field : clazz.getDeclaredFields()) {
      field.setAccessible(true); // make private member accessible
      try {
        Object value1 = field.get(obj1);
        Object value2 = field.get(obj2);
        if (value1 == null) {
          if (value2 != null) {
            System.out.println(ANSI_RED + field + ": " + value1 + " != " + value2 + ANSI_RESET);
            result = false;
          }
        } else if (!value1.equals(value2)) {
          System.out.println(ANSI_RED + field + ": " + value1 + " != " + value2 + ANSI_RESET);
          result = false;
        }
      } catch (IllegalAccessException e) {
        throw new RuntimeException("Error accessing field values", e);
      }
    }

    return result;
  }
}
