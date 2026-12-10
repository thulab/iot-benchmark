package cn.edu.tsinghua.iot.benchmark.iotdb200;

import org.apache.iotdb.rpc.IoTDBConnectionException;

import cn.edu.tsinghua.iot.benchmark.client.operation.Operation;
import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.ConfigDescriptor;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.entity.Sensor;
import cn.edu.tsinghua.iot.benchmark.entity.enums.SQLDialect;
import cn.edu.tsinghua.iot.benchmark.iotdb200.utils.IoTDBUtils;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.schema.schemaImpl.DeviceSchema;
import cn.edu.tsinghua.iot.benchmark.tsdb.DBConfig;
import cn.edu.tsinghua.iot.benchmark.tsdb.TsdbException;
import com.google.gson.Gson;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class IoTDBRestAPI extends IoTDB implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(IoTDBRestAPI.class);
  private static final Gson GSON = new Gson();
  private final OkHttpClient client;
  private final OkHttpClient queryClient;
  private final HttpUrl baseURL;
  private final DBConfig dbConfig;
  protected static final Config config = ConfigDescriptor.getInstance().getConfig();

  public IoTDBRestAPI(DBConfig dbConfig) throws IoTDBConnectionException {
    super(dbConfig, false);
    this.dbConfig = dbConfig;
    long writeTimeout = config.getWRITE_OPERATION_TIMEOUT_MS();
    long readTimeout = config.getREAD_OPERATION_TIMEOUT_MS();
    client =
        new OkHttpClient.Builder()
            .followSslRedirects(false)
            .connectTimeout(writeTimeout, TimeUnit.MILLISECONDS)
            .readTimeout(writeTimeout, TimeUnit.MILLISECONDS)
            .writeTimeout(writeTimeout, TimeUnit.MILLISECONDS)
            .callTimeout(writeTimeout, TimeUnit.MILLISECONDS)
            .build();
    queryClient =
        client
            .newBuilder()
            .readTimeout(readTimeout, TimeUnit.MILLISECONDS)
            .callTimeout(readTimeout, TimeUnit.MILLISECONDS)
            .build();
    baseURL =
        new HttpUrl.Builder()
            .scheme(config.isUSE_SSL() ? "https" : "http")
            .host(dbConfig.getHOST().get(0))
            .port(config.getREST_PORT())
            .build();
  }

  private Request constructRequest(String api, String json) {
    RequestBody jsonBody = RequestBody.create(MediaType.parse("application/json"), json);
    return new Request.Builder()
        .url(baseURL.resolve(api))
        .header("Authorization", config.getREST_AUTHORIZATION())
        .post(jsonBody)
        .build();
  }

  @Override
  public void init() throws TsdbException {}

  @Override
  public void cleanup() throws TsdbException {
    boolean table = isTableMode();
    try {
      for (String sql : IoTDBUtils.getCleanupStatements(dbConfig, config, table)) {
        executeNonQuery(sql, table);
      }
    } catch (IOException | IllegalArgumentException e) {
      throw new TsdbException("IoTDB REST cleanup failed", e);
    }
    LOGGER.info("Finish clean data!");
  }

  @Override
  public void close() throws TsdbException {
    client.dispatcher().cancelAll();
    client.dispatcher().executorService().shutdownNow();
    client.connectionPool().evictAll();
    super.close();
  }

  @Override
  public Status insertOneBatch(IBatch batch) {
    String api = isTableMode() ? "/rest/table/v1/insertTablet" : "/rest/v2/insertTablet";
    try {
      List<String> payloads = new ArrayList<>();
      payloads.add(generatePayload(batch));
      while (batch.hasNext()) {
        batch.next();
        payloads.add(generatePayload(batch));
      }
      for (String payload : payloads) {
        Request request = constructRequest(api, payload);
        try (Response response = client.newCall(request).execute()) {
          checkResponseStatus(response, false);
        }
      }
      return new Status(true);
    } catch (IOException | RuntimeException e) {
      return new Status(false, e, "REST insert failed");
    }
  }

  private String generatePayload(IBatch batch) {
    return isTableMode() ? generateTablePayload(batch) : generateTreePayload(batch);
  }

  private String generateTreePayload(IBatch batch) {
    DeviceSchema schema = batch.getDeviceSchema();
    IoTDBRestPayload payload = new IoTDBRestPayload();
    payload.device = String.format("%s.%s", rootSeriesName, schema.getDevicePath());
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

  private String generateTablePayload(IBatch batch) {
    DeviceSchema schema = batch.getDeviceSchema();
    IoTDBTableRestPayload payload = new IoTDBTableRestPayload();
    payload.database = dbConfig.getDB_NAME() + "_" + schema.getGroup();
    payload.table = schema.getTable();

    for (Sensor sensor : schema.getSensors()) {
      payload.column_names.add(sensor.getName());
      payload.column_categories.add("FIELD");
      payload.data_types.add(sensor.getSensorType().name);
    }
    payload.column_names.add("device_id");
    payload.column_categories.add("TAG");
    payload.data_types.add("STRING");
    for (String key : schema.getTags().keySet()) {
      payload.column_names.add(key);
      payload.column_categories.add("TAG");
      payload.data_types.add("STRING");
    }

    for (Record record : batch.getRecords()) {
      payload.timestamps.add(record.getTimestamp());
      List<Object> row = new ArrayList<>(record.getRecordDataValue());
      row.add(schema.getDevice());
      for (String key : schema.getTags().keySet()) {
        row.add(schema.getTags().get(key));
      }
      payload.values.add(row);
    }
    return GSON.toJson(payload);
  }

  @Override
  protected Status executeQueryAndGetStatus(String sql, Operation operation) {
    return executeQueryAndGetStatus(sql);
  }

  private Status executeQueryAndGetStatus(String sql) {
    String api = isTableMode() ? "/rest/table/v1/query" : "/rest/v2/query";
    try {
      Request request = constructRequest(api, GSON.toJson(new IoTDBRestSql(sql)));
      try (Response response = queryClient.newCall(request).execute()) {
        IoTDBRestQueryResult queryResult =
            GSON.fromJson(readResponse(response), IoTDBRestQueryResult.class);
        if (queryResult == null) {
          throw new IOException("REST query response body is empty");
        }
        if (queryResult.code != null && queryResult.code != 200) {
          throw new IOException("IoTDB returned status " + queryResult.code);
        }
        if (queryResult.timestamps != null) {
          return new Status(true, queryResult.timestamps.size());
        }
        if (queryResult.values != null) {
          return new Status(true, queryResult.values.size());
        }
        throw new IOException("REST query response has no result data");
      }
    } catch (IOException | RuntimeException e) {
      return new Status(false, e, "REST query failed");
    }
  }

  private void executeNonQuery(String sql, boolean table) throws IOException {
    String api = table ? "/rest/table/v1/nonQuery" : "/rest/v2/nonQuery";
    Request request = constructRequest(api, GSON.toJson(new IoTDBRestSql(sql)));
    try (Response response = client.newCall(request).execute()) {
      checkResponseStatus(response, !table);
    }
  }

  private boolean isTableMode() {
    return config.getIoTDB_DIALECT_MODE() == SQLDialect.TABLE;
  }

  private void checkResponseStatus(Response response, boolean allowMissingTarget)
      throws IOException {
    IoTDBRestStatus status;
    try {
      status = GSON.fromJson(readResponse(response), IoTDBRestStatus.class);
    } catch (RuntimeException e) {
      throw new IOException("Invalid IoTDB REST status response", e);
    }
    if (status == null) {
      throw new IOException("IoTDB REST returned no status");
    }
    if (status.code != 200
        && !(allowMissingTarget && IoTDBUtils.isMissingCleanupTarget(status.code))) {
      throw new IOException("IoTDB returned status " + status.code);
    }
  }

  private String readResponse(Response response) throws IOException {
    if (!response.isSuccessful()) {
      throw new IOException("IoTDB REST returned HTTP " + response.code());
    }
    ResponseBody body = response.body();
    if (body == null) {
      throw new IOException("IoTDB REST response has no body");
    }
    return body.string();
  }

  private static class IoTDBRestPayload {
    public String device;
    public boolean is_aligned;
    public List<List<Object>> values;
    public List<String> data_types;
    public List<String> measurements;
    public List<Long> timestamps;
  }

  private static class IoTDBRestQueryResult {
    public Integer code;
    public List<Long> timestamps;
    public List<List<Object>> values;
  }

  private static class IoTDBRestStatus {
    public int code;
  }

  private static class IoTDBRestSql {
    public final String sql;

    private IoTDBRestSql(String sql) {
      this.sql = sql;
    }
  }

  private static class IoTDBTableRestPayload {
    public final List<Long> timestamps = new ArrayList<>();
    public final List<String> column_names = new ArrayList<>();
    public final List<String> column_categories = new ArrayList<>();
    public final List<String> data_types = new ArrayList<>();
    public final List<List<Object>> values = new ArrayList<>();
    public String table;
    public String database;
  }
}
