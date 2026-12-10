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

package cn.edu.tsinghua.iot.benchmark.client.real;

import cn.edu.tsinghua.iot.benchmark.client.progress.TaskProgress;
import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.workload.query.impl.VerificationQuery;

import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;

public class RealDataSetQueryClient extends RealBaseClient {

  private final Random random = new Random(config.getDATA_SEED() + clientThreadId);

  public RealDataSetQueryClient(
      int id, CountDownLatch countDownLatch, CyclicBarrier barrier, TaskProgress taskProgress) {
    super(id, countDownLatch, barrier, taskProgress);
  }

  /** Do Operations */
  @Override
  protected void doTest() {
    while (!isStop.get()) {
      try {
        IBatch batch = dataWorkLoad.getOneBatch();
        if (batch == null) {
          break;
        }
        long start = 0;
        if (config.getOP_MIN_INTERVAL() > 0) {
          start = System.currentTimeMillis();
        }
        VerificationQuery verificationQuery = queryWorkLoad.getVerifiedQuery(batch);
        recordVerificationStatus(dbWrapper.verificationQuery(verificationQuery));
        taskProgress.incrementLoopIndex();
        if (isStop.get()) {
          break;
        }
        if (config.getOP_MIN_INTERVAL() > 0) {
          long opMinInterval;
          if (config.isOP_MIN_INTERVAL_RANDOM()) {
            opMinInterval = (long) (random.nextDouble() * config.getOP_MIN_INTERVAL());
          } else {
            opMinInterval = config.getOP_MIN_INTERVAL();
          }
          long elapsed = System.currentTimeMillis() - start;
          if (elapsed < opMinInterval) {
            try {
              LOGGER.debug("[Client-{}] sleep {} ms.", clientThreadId, opMinInterval - elapsed);
              Thread.sleep(opMinInterval - elapsed);
            } catch (InterruptedException e) {
              LOGGER.error("Wait for next operation failed because ", e);
            }
          }
        }
      } catch (Exception e) {
        throw new IllegalStateException("Dataset replay failed", e);
      }
    }
  }
}
