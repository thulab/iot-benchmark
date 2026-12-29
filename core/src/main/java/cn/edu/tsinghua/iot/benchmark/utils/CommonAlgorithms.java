/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package cn.edu.tsinghua.iot.benchmark.utils;

import cn.edu.tsinghua.iot.benchmark.conf.Config;
import cn.edu.tsinghua.iot.benchmark.conf.Constants;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;

import java.util.HashMap;
import java.util.Map;

public class CommonAlgorithms {
  private CommonAlgorithms() {}

  /** Assigns a device to a table or a table to a database without loading the config singleton. */
  public static int mappingId(
      int objectId, int objectNumber, int allocatingObjectNumber, String strategy)
      throws WorkloadException {
    switch (strategy) {
      case Constants.MOD_SG_ASSIGN_MODE:
        return objectId % allocatingObjectNumber;
      case Constants.HASH_SG_ASSIGN_MODE:
        return String.valueOf(objectId).hashCode() % allocatingObjectNumber;
      case Constants.DIV_SG_ASSIGN_MODE:
        int itemPerObject = objectNumber / allocatingObjectNumber;
        return itemPerObject == 0 ? objectId : (objectId / itemPerObject) % allocatingObjectNumber;
      default:
        throw new WorkloadException("Unsupported SG_STRATEGY: " + strategy);
    }
  }

  /**
   * Distribute devices to clients as balance as possible. For example, 100 devices, 8 clients, the
   * result will be {13,13,13,13,12,12,12,12}.
   *
   * @return Map{clientID, how many devices should it take}
   */
  public static Map<Integer, Integer> distributeDevicesToClients(
      final int deviceNumber, final int clientNumber) {
    return distributeDevicesStrategy(deviceNumber, clientNumber);
  }

  /** Table sizes for the actual device ID range, including the benchmark cluster offset. */
  public static Map<Integer, Integer> devicesPerTable(Config config) throws WorkloadException {
    int devices = config.getDEVICE_NUMBER();
    int tables = config.getIoTDB_TABLE_NUMBER();
    String strategy = config.getSG_STRATEGY();
    // Table mode requires DEVICE_NUMBER to be divisible by the number of tables.
    if (Constants.MOD_SG_ASSIGN_MODE.equals(strategy)
        || Constants.DIV_SG_ASSIGN_MODE.equals(strategy)) {
      return distributeDevicesToTable(devices, tables);
    }
    Map<Integer, Integer> counts = new HashMap<>();
    for (int i = 0; i < devices; i++) {
      int table = mappingId(config.getFIRST_DEVICE_INDEX() + i, devices, tables, strategy);
      counts.merge(table, 1, Integer::sum);
    }
    return counts;
  }

  public static Map<Integer, Integer> distributeDevicesToTable(
      final int deviceNumber, final int tableNumber) {
    return distributeDevicesStrategy(deviceNumber, tableNumber);
  }

  private static Map<Integer, Integer> distributeDevicesStrategy(
      final int deviceNumber, final int clientOrTableNumber) {
    final int eachTargetDeviceNum = deviceNumber / clientOrTableNumber;
    final int leftTargetDeviceNum = deviceNumber % clientOrTableNumber;
    Map<Integer, Integer> result = new HashMap<>();
    for (int id = 0; id < clientOrTableNumber; id++) {
      int deviceNum = (id < leftTargetDeviceNum) ? eachTargetDeviceNum + 1 : eachTargetDeviceNum;
      result.put(id, deviceNum);
    }
    return result;
  }
}
