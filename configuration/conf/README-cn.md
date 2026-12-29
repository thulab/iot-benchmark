# config.propertities部分配置项说明

## DEVICE_NUM_PER_WRITE

以下简称为DNW。

### 含义

单次写入所包含的设备数量。

### 与其它参数的搭配

DNW=1时，搭配效果应与加入跨设备Batch之前完全一致，**此处分析DNW＞1的情况**

- 与DB_SWITCH：
  - 数据库版本：IoTDB-110及更新版本
  - 树模型的 `SESSION_BY_RECORDS` 和 IoTDB-200 的 `SESSION_BY_TABLET` 支持多设备写入。`SESSION_BY_RECORD` 要求 DNW=1。
  - IoTDB-200 的 `SESSION_BY_TABLET` 在树模型下为每台设备构造一个 Tablet，DNW>1 时调用 `insertTablets` 或 `insertAlignedTablets`。表模型下同一张表的多台设备共用一个 Tablet。
- 表模型要求每张表的实际设备数都能被 DNW 整除。`SG_STRATEGY=hash` 可能导致各表大小不同，启动时会按实际分配校验。
- 与BATCH_SIZE_PER_WRITE：BATCH_SIZE_PER_WRITE含义为单次向单个设备写入的行数，单次写入的总行数为DNW×BATCH_SIZE_PER_WRITE
- 与IS_CLIENT_BIND：支持true与false
- 与IS_SENSOR_TS_ALIGNMENT：暂不支持此配置项为false

## VARIANT 列

在 `testWithDefaultPath` 模式下，IoTDB-200 的合成写入支持不同设备的同名测点使用不同类型。同一设备的同一测点在所有批次中保持相同类型。

```properties
DB_SWITCH=IoTDB-200-SESSION_BY_TABLET
IoTDB_DIALECT_MODE=tree
TEMPLATE=false
DEVICE_NUMBER=100
SENSOR_NUMBER=4
DATA_SEED=666
INSERT_DATATYPE_PROPORTION=0:1:0:0:0:0:0:0:0:0:0:1
VARIANT_DATATYPE_PROPORTION=0:7:0:0:2:0:1:0:0:0:0
```

- `INSERT_DATATYPE_PROPORTION` 控制列数，顺序为 `BOOLEAN:INT32:INT64:FLOAT:DOUBLE:TEXT:STRING:BLOB:TIMESTAMP:DATE:OBJECT:VARIANT`。上例的前两列为 INT32，后两列为 VARIANT。
- `VARIANT_DATATYPE_PROPORTION` 使用前 11 种类型的顺序，最多 11 位。两项配置都允许省略末尾的零，权重必须非负且总和大于零。上例每个 VARIANT 列有 70 台设备用 INT32，20 台用 DOUBLE，10 台用 STRING。
- 所有 VARIANT 列共用一组权重。每列独立按最大余数法分配设备，再按 `DATA_SEED` 和列号打乱顺序。续写时请保持设备总数及分组、列配置、权重和种子不变。
- 树模型按全部设备分配，建序列和写入均使用真实类型。支持 `SESSION_BY_TABLET`、`SESSION_BY_RECORDS` 和 `SESSION_BY_RECORD`，须关闭模板，不能把 OBJECT 作为真实类型。
- 表模型按每张表单独分配，列声明为 `VARIANT FIELD`，仅支持 `SESSION_BY_TABLET`。需要支持 VARIANT 的 IoTDB 服务端和 Session 客户端。当前已在客户端验证建表 SQL、Tablet 构造和查询生成，服务端联调待完成。

### 查询 VARIANT 列

只有选中的 VARIANT 列涉及类型限制时，生成器才检查各设备的真实类型。普通读取、COUNT 和最新点查询可混用不同类型。值过滤、SUM、AVG 要求该列在所选设备上均为数值类型。MIN/MAX 要求每列有可比较的公共类型，四种数值类型可混用，其他类型必须相同且受相应模型支持。带值过滤的聚合还要满足数值过滤要求。

普通 DATE 和 TIMESTAMP 列可用于值过滤。SUM、AVG 等数值聚合无论是否带值过滤，都只选择 INT32、INT64、FLOAT 或 DOUBLE。

启动时会检查 `OPERATION_PROPORTION` 中启用的查询。如果普通列数量不足，且没有一张表的 VARIANT 列能提供足够的兼容设备，启动将失败。树模型按全部设备检查。此检查无法保证多列有足够的共同设备。

遇到不兼容的列时，生成器优先为原设备换列。列数仍不足时，表模型在同一张表内重新选择设备，树模型可跨设备组重选。每次重选最多查找 5,000 万次设备类型。达到上限仍未匹配时会报告 `Cannot select`，可以调小 `QUERY_DEVICE_NUM` 或 `QUERY_SENSOR_NUM`。生成的 SQL 不会额外添加 CAST。固定查询按选列规则分别缓存结果。
