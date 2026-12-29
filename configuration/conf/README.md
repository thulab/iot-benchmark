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
  - In the tree model, `SESSION_BY_RECORDS` supports multiple devices. IoTDB-200 also supports multiple non-aligned devices with `SESSION_BY_TABLET` when `IOTDB_TEST_INSERT_STAGE` is set. Each device has its own Tablet in one SDK call. Table-model Session writes use a single Tablet containing all device rows.
- With `BATCH_SIZE_PER_WRITE`: `BATCH_SIZE_PER_WRITE` refers to the number of rows written to a single device in a single write operation. The total number of rows written in a single operation is `DNW` × `BATCH_SIZE_PER_WRITE`.
- With `IS_CLIENT_BIND`: True and false are both supported.
- With `IS_SENSOR_TS_ALIGNMENT`: This configuration item is currently not supported as false.