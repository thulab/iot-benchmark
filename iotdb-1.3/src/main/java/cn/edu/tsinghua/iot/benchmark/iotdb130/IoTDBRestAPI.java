package cn.edu.tsinghua.iot.benchmark.iotdb130;

import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.tsdb.DBConfig;
import cn.edu.tsinghua.iot.benchmark.tsdb.TsdbException;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class IoTDBRestAPI extends IoTDB {
  private static final Gson GSON = new Gson();
  private final OkHttpClient client;
  private final HttpUrl baseUrl;

  public IoTDBRestAPI(DBConfig dbConfig) {
    super(dbConfig);
    baseUrl =
        new HttpUrl.Builder()
            .scheme(config.isUSE_SSL() ? "https" : "http")
            .host(dbConfig.getHOST().get(0))
            .port(config.getREST_PORT())
            .build();
    client =
        new OkHttpClient.Builder()
            .followSslRedirects(false)
            .connectTimeout(config.getWRITE_OPERATION_TIMEOUT_MS(), TimeUnit.MILLISECONDS)
            .readTimeout(config.getREAD_OPERATION_TIMEOUT_MS(), TimeUnit.MILLISECONDS)
            .writeTimeout(config.getWRITE_OPERATION_TIMEOUT_MS(), TimeUnit.MILLISECONDS)
            .build();
  }

  private Request constructRequest(String api, String json) {
    RequestBody jsonBody = RequestBody.create(MediaType.parse("application/json"), json);
    return new Request.Builder()
        .url(baseUrl.newBuilder().encodedPath(api).build())
        .header("Authorization", config.getREST_AUTHORIZATION())
        .post(jsonBody)
        .build();
  }

  @Override
  public void init() throws TsdbException {}

  @Override
  public void cleanup() throws TsdbException {
    for (String sql : cleanupDatabaseStatements()) {
      try {
        int code = readStatusCode("/rest/v2/nonQuery", sqlPayload(sql));
        if (code != 200 && !isMissingDatabase(code)) {
          throw new IOException("IoTDB returned status " + code);
        }
      } catch (IOException | RuntimeException e) {
        throw new TsdbException("Failed to clean up IoTDB benchmark databases", e);
      }
    }
  }

  @Override
  public void close() {
    client.connectionPool().evictAll();
    client.dispatcher().executorService().shutdown();
  }

  @Override
  public Status insertOneBatch(IBatch batch) {
    try {
      int code = readStatusCode("/rest/v2/insertTablet", generatePayload(batch));
      if (code != 200) {
        throw new IOException("IoTDB returned status " + code);
      }
      return new Status(true);
    } catch (IOException | RuntimeException e) {
      return new Status(false, e, "IoTDB REST insert failed");
    }
  }

  private String generatePayload(IBatch batch) {
    DeviceSchema schema = batch.getDeviceSchema();
    IoTDBRestPayload payload = new IoTDBRestPayload();
    payload.device = getDevicePath(schema);
    payload.is_aligned = config.isIS_SENSOR_TS_ALIGNMENT();

    List<String> measurements = new ArrayList<>();
    List<String> dataTypes = new ArrayList<>();
    for (Sensor sensor : schema.getSensors()) {
      measurements.add(sensor.getName());
      dataTypes.add(sensor.getSensorType().name);
    }
    payload.measurements = measurements;
    payload.data_types = dataTypes;

    List<Long> timestamps = new ArrayList<>();
    List<List<Object>> values = new ArrayList<>();
    for (Record record : batch.getRecords()) {
      timestamps.add(record.getTimestamp());
      List<Object> row = record.getRecordDataValue();
      for (int j = 0; j < row.size(); j++) {
        if (values.size() <= j) {
          values.add(new ArrayList<>());
        }
        values.get(j).add(row.get(j));
      }
    }
    payload.timestamps = timestamps;
    payload.values = values;

    return GSON.toJson(payload);
  }

  @Override
  protected Status executeQueryAndGetStatus(String sql, Operation operation) {
    return executeQueryAndGetStatus(sql);
  }

  private Status executeQueryAndGetStatus(String sql) {
    try {
      JsonObject body = execute("/rest/v2/query", sqlPayload(sql));
      if (body.has("code") && body.get("code").getAsInt() != 200) {
        throw new IOException("IoTDB returned status " + body.get("code").getAsInt());
      }
      IoTDBRestQueryResult result = GSON.fromJson(body, IoTDBRestQueryResult.class);
      if (result.values == null) {
        throw new IOException("IoTDB REST query did not return values");
      }
      long rows =
          result.timestamps == null
              ? (result.values.isEmpty() ? 0 : result.values.get(0).size())
              : result.timestamps.size();
      return new Status(true, rows);
    } catch (IOException | RuntimeException e) {
      return new Status(false, e, "IoTDB REST query failed");
    }
  }

  private String sqlPayload(String sql) {
    return GSON.toJson(Collections.singletonMap("sql", sql));
  }

  private int readStatusCode(String path, String json) throws IOException {
    JsonObject body = execute(path, json);
    if (!body.has("code")) {
      throw new IOException("IoTDB REST response does not contain a status code");
    }
    return body.get("code").getAsInt();
  }

  private JsonObject execute(String path, String json) throws IOException {
    try (Response response = client.newCall(constructRequest(path, json)).execute()) {
      if (!response.isSuccessful()) {
        throw new IOException("IoTDB REST returned HTTP " + response.code());
      }
      JsonObject body =
          response.body() == null
              ? null
              : GSON.fromJson(response.body().charStream(), JsonObject.class);
      if (body == null) {
        throw new IOException("IoTDB REST response is empty");
      }
      return body;
    }
  }
}
