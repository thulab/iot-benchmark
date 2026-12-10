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

package cn.edu.tsinghua.iot.benchmark.client.generate;

import cn.edu.tsinghua.iot.benchmark.client.progress.TaskProgress;
import cn.edu.tsinghua.iot.benchmark.entity.DeviceSummary;
import cn.edu.tsinghua.iot.benchmark.measurement.Status;
import cn.edu.tsinghua.iot.benchmark.tsdb.TsdbException;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.DeviceQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.concurrent.*;

public class GenerateDataDeviceClient extends GenerateBaseClient {

  private static final Logger LOGGER = LoggerFactory.getLogger(GenerateDataDeviceClient.class);
  private final long verificationStepSize =
      Math.multiplyExact(
          Math.multiplyExact(config.getVERIFICATION_STEP_SIZE(), config.getPOINT_STEP()),
          config.getBATCH_SIZE_PER_WRITE());
  private volatile int now = 0;

  public GenerateDataDeviceClient(
      int id, CountDownLatch countDownLatch, CyclicBarrier barrier, TaskProgress taskProgress) {
    super(id, countDownLatch, barrier, taskProgress);
  }

  @Override
  protected void doTest() {
    try {
      for (int i = 0;
          !isStop.get() && i < config.getDEVICE_NUMBER() / config.getDATA_CLIENT_NUMBER() + 1;
          i++) {
        DeviceQuery deviceQuery = queryWorkLoad.getDeviceQuery();
        if (deviceQuery == null) {
          break;
        }
        DeviceSummary deviceSummary = dbWrapper.deviceSummary(deviceQuery);
        if (deviceSummary == null) {
          throw new IllegalStateException("Cannot determine the device's verification range");
        }
        ScheduledExecutorService pointService = Executors.newSingleThreadScheduledExecutor();
        String currentThread = Thread.currentThread().getName();
        // print current progress periodically
        now = 0;
        pointService.scheduleAtFixedRate(
            () -> {
              String percent =
                  String.format(
                      "%.2f",
                      now
                          * 100.0D
                          / (deviceSummary.getTotalLineNumber() * config.getSENSOR_NUMBER()));
              LOGGER.info(
                  "{} has checked {} ({}%) data point for {}.",
                  currentThread, now, percent, deviceQuery.getDeviceSchema().getDevice());
            },
            1,
            config.getLOG_PRINT_INTERVAL(),
            TimeUnit.SECONDS);
        try {
          long queryStartTime = deviceSummary.getMinTimeStamp();
          while (!isStop.get() && queryStartTime <= deviceSummary.getMaxTimeStamp()) {
            long queryEndTime = Math.addExact(queryStartTime, verificationStepSize);
            DeviceQuery query = deviceQuery.getTotalDeviceQuery(queryStartTime, queryEndTime);
            Status status = dbWrapper.deviceQuery(query);
            recordVerificationStatus(status);
            if (status != null && status.isOk()) {
              now += status.getQueryResultPointNum();
            }
            queryStartTime = queryEndTime;
          }
        } finally {
          pointService.shutdownNow();
        }
      }
    } catch (SQLException | TsdbException sqlException) {
      throw new IllegalStateException("Device verification failed", sqlException);
    }
  }
}
