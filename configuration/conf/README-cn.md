# config.propertities部分配置项说明

## DEVICE_NUM_PER_WRITE

以下简称为DNW。

### 含义

单次写入所包含的设备数量。

### 与其它参数的搭配

DNW=1时，搭配效果应与加入跨设备Batch之前完全一致，**此处分析DNW＞1的情况**

- 与DB_SWITCH：
  - 数据库版本：IoTDB-110及更新版本
  - 树模型的 `SESSION_BY_RECORDS` 支持多设备。IoTDB-200 设置 `IOTDB_TEST_INSERT_STAGE` 且 `VECTOR=false` 时，`SESSION_BY_TABLET` 也支持多设备，每个设备一个 Tablet，一批调用一次 SDK。表模型 Session 将多个设备的行放入同一张表的一个 Tablet。
- 与BATCH_SIZE_PER_WRITE：BATCH_SIZE_PER_WRITE含义为单次向单个设备写入的行数，单次写入的总行数为DNW×BATCH_SIZE_PER_WRITE
- 与IS_CLIENT_BIND：支持true与false
- 与IS_SENSOR_TS_ALIGNMENT：暂不支持此配置项为false

