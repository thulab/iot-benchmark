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

package cn.edu.tsinghua.iot.benchmark.workload;

import cn.edu.tsinghua.iot.benchmark.entity.Batch.IBatch;
import cn.edu.tsinghua.iot.benchmark.entity.Record;
import cn.edu.tsinghua.iot.benchmark.exception.WorkloadException;
import cn.edu.tsinghua.iot.benchmark.source.DataReader;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

public class RealDataWorkLoad extends DataWorkLoad implements Closeable {

  private final DataReader dataReader;
  private final long batchNumber;

  public RealDataWorkLoad(List<String> files) {
    dataReader = DataReader.getInstance(files);
    batchNumber =
        config.isIS_COPY_MODE() && !files.isEmpty()
            ? config.getLOOP()
            : (long) files.size() * config.getBIG_BATCH_SIZE();
  }

  @Override
  public IBatch getOneBatch() throws WorkloadException {
    if (dataReader.hasNextBatch()) {
      IBatch batch = dataReader.nextBatch();
      if (config.isIS_RECENT_QUERY()) {
        for (Record record : batch.getRecords()) {
          currentTimestamp = Math.max(currentTimestamp, record.getTimestamp());
        }
      }
      return batch;
    } else {
      return null;
    }
  }

  @Override
  public void close() throws IOException {
    dataReader.close();
  }

  @Override
  public long getBatchNumber() {
    return batchNumber;
  }
}
