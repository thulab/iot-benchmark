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

package cn.edu.tsinghua.iot.benchmark.iotdb130;

import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.tsdb.DBConfig;
import cn.edu.tsinghua.iot.benchmark.tsdb.TsdbException;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class IoTDBRestAPITest {
  static {
    System.setProperty(
        "benchmark-conf",
        Paths.get("..", "configuration", "conf").toAbsolutePath().normalize().toString());
  }

  private static final Config CONFIG = ConfigDescriptor.getInstance().getConfig();

  private final AtomicReference<String> request = new AtomicReference<>();
  private HttpServer server;
  private IoTDBRestAPI adapter;
  private int originalPort;
  private boolean originalUseSsl;

  @Before
  public void setUp() throws Exception {
    originalPort = CONFIG.getREST_PORT();
    originalUseSsl = CONFIG.isUSE_SSL();
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    CONFIG.setREST_PORT(server.getAddress().getPort());
    CONFIG.setUSE_SSL(false);
    DBConfig dbConfig = new DBConfig();
    dbConfig.setHOST(Collections.singletonList("127.0.0.1"));
    dbConfig.setDB_NAME("benchmark_rest");
    adapter = new IoTDBRestAPI(dbConfig);
  }

  @After
  public void tearDown() {
    adapter.close();
    server.stop(0);
    CONFIG.setREST_PORT(originalPort);
    CONFIG.setUSE_SSL(originalUseSsl);
  }

  @Test
  public void queryBusinessFailureReturnsFailure() {
    respond("/rest/v2/query", 200, "{\"code\":700}");
    Status status =
        adapter.executeQueryAndGetStatus("select * from root.db.d", Operation.RANGE_QUERY);
    assertFalse(status.isOk());
    assertNotNull(status.getException());
  }

  @Test
  public void aggregateWithQuotedSqlUsesConfiguredPortAndKeepsSqlIntact() {
    respond("/rest/v2/query", 200, "{\"expressions\":[\"count(s_0)\"],\"values\":[[1]]}");
    String sql = "select count(s_0) as \"row count\" from root.db.d";
    Status status = adapter.executeQueryAndGetStatus(sql, Operation.AGG_RANGE_QUERY);
    assertTrue(status.isOk());
    assertEquals(1, status.getQueryResultPointNum());
    assertEquals(
        sql, JsonParser.parseString(request.get()).getAsJsonObject().get("sql").getAsString());
  }

  @Test(expected = TsdbException.class)
  public void cleanupReportsHttpFailureForBenchmarkNamespace() throws TsdbException {
    respond("/rest/v2/nonQuery", 403, "{\"code\":700}");
    assertTrue(
        adapter.cleanupDatabaseStatements().stream()
            .allMatch(sql -> sql.startsWith("delete database root." + "`benchmark_rest`.")));
    adapter.cleanup();
  }

  private void respond(String path, int httpStatus, String responseBody) {
    byte[] body = responseBody.getBytes(StandardCharsets.UTF_8);
    server.createContext(
        path,
        exchange -> {
          request.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
          exchange.getResponseHeaders().set("Content-Type", "application/json");
          exchange.sendResponseHeaders(httpStatus, body.length);
          try (var response = exchange.getResponseBody()) {
            response.write(body);
          }
        });
    server.start();
  }
}
