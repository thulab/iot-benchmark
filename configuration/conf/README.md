# Some Configuration Item in config.properties

## DEVICE_NUM_PER_WRITE

Abbreviated as `DNW` below.

### Meaning

The number of devices included in a single write.

### Combination with Other Parameters

When `DNW`=1, the combination effect should be exactly the same as before adding `MultiDeviceBatch`. 

So we only analyze the case where `DNW`>1.

- With `DB_SWITCH`:
  - Database version: Currently only supports `IoTDB-110` and newer.
  - Tree sessions support multiple devices with `SESSION_BY_RECORDS` and with IoTDB-200 `SESSION_BY_TABLET`. Use DNW=1 for `SESSION_BY_RECORD`.
  - IoTDB-200 tree sessions build one Tablet per device and call `insertTablets` or `insertAlignedTablets` when DNW>1. Table sessions combine rows from devices in the same table into a single Tablet.
- In table mode, the actual device count in each table must be divisible by DNW. Startup validation checks the distribution because `SG_STRATEGY=hash` can assign different numbers of devices to each table.
- With `BATCH_SIZE_PER_WRITE`: `BATCH_SIZE_PER_WRITE` refers to the number of rows written to a single device in a single write operation. The total number of rows written in a single operation is `DNW` × `BATCH_SIZE_PER_WRITE`.
- With `IS_CLIENT_BIND`: True and false are both supported.
- With `IS_SENSOR_TS_ALIGNMENT`: This configuration item is currently not supported as false.

## VARIANT fields

With `testWithDefaultPath`, synthetic IoTDB-200 writes can use different types for the same field on different devices. Each device keeps the same type for each field across batches.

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

- `INSERT_DATATYPE_PROPORTION` weights fields in the order `BOOLEAN:INT32:INT64:FLOAT:DOUBLE:TEXT:STRING:BLOB:TIMESTAMP:DATE:OBJECT:VARIANT`. The example creates two INT32 fields followed by two VARIANT fields.
- `VARIANT_DATATYPE_PROPORTION` accepts at most 11 weights in the same order, ending with OBJECT. Both settings accept omitted trailing zeros and require nonnegative weights with a positive sum. In the example, each VARIANT field uses INT32 on 70 devices, DOUBLE on 20 and STRING on 10.
- All VARIANT fields share the same weights. The benchmark allocates devices by the largest remainder method and independently shuffles each field using `DATA_SEED` and the column index. Keep device counts and grouping, field configuration, weights and seed unchanged when appending data.
- Tree sessions allocate across all devices and use the concrete types for both schema creation and writes. They support `SESSION_BY_TABLET`, `SESSION_BY_RECORDS` and `SESSION_BY_RECORD`. Disable templates and leave the OBJECT weight at zero.
- Table sessions allocate devices separately within each table. They declare each field as `VARIANT FIELD` and require `SESSION_BY_TABLET`. The IoTDB server and Session client must both support VARIANT. Table DDL, Tablet construction and query generation have client-side tests. Server integration is pending.

### Querying VARIANT fields

The generator checks concrete types only when a selected VARIANT field needs a type restriction. Raw reads, COUNT and latest-point queries accept mixed types. Value filters, SUM and AVG require numeric types on every selected device. MIN and MAX require a common orderable type per field. The four numeric types can be mixed. Other types must match and be supported by the model. For a filtered aggregate the numeric predicate also applies.

Ordinary DATE and TIMESTAMP fields support value filters. Numeric aggregates such as SUM and AVG select only INT32, INT64, FLOAT and DOUBLE, even when the query includes a value filter.

At startup, the benchmark checks queries enabled by `OPERATION_PROPORTION`. It rejects workloads with too few eligible ordinary fields if no table has enough compatible devices for a VARIANT field. The tree model checks all devices together. This check cannot guarantee that multiple fields share enough compatible devices.

If the original devices have too few compatible fields, the generator tries other fields first, then other devices within the same table or across tree groups. Each device search has a limit of 50 million type lookups. If the search reports `Cannot select`, try reducing `QUERY_DEVICE_NUM` or `QUERY_SENSOR_NUM`. No CAST is added. Fixed queries cache selections separately when the eligibility rules differ.
