/*
 * Copyright © 2026 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.flinkrunner.connector.camel.source.ack;

import com.datasqrl.flinkrunner.connector.camel.source.polling.UnitWatermarks;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordEmitter;

/**
 * Emits mapped values and hands every exchange, emitted or dropped, to {@link PendingAcks}. Runs on
 * the mailbox thread, so the next snapshot covers exactly what was emitted before it.
 *
 * <p>Records carry their poll's timestamp, and a poll is a unit of {@link UnitWatermarks}.
 */
final class AckRecordEmitter<OUT> implements RecordEmitter<AckRecord<OUT>, OUT, AckSplit> {

  private final PendingAcks pendingAcks;
  private final UnitWatermarks watermarks;

  AckRecordEmitter(PendingAcks pendingAcks, boolean pollWatermarks) {
    this.pendingAcks = pendingAcks;
    this.watermarks = new UnitWatermarks(pollWatermarks);
  }

  @Override
  public void emitRecord(AckRecord<OUT> record, SourceOutput<OUT> output, AckSplit split) {
    switch (record.kind()) {
      case POLL_START -> {
        watermarks.pollStarted(output, record.timestamp());
        watermarks.unitStarted(false);
      }
      case RECORD -> {
        if (record.value() != null) {
          watermarks.collect(output, record.value(), record.timestamp());
        }
        pendingAcks.add(record.exchange());
      }
      case POLL_END -> {
        watermarks.unitCompleted(output, record.timestamp());
        watermarks.pollCompleted(output);
      }
    }
  }
}
