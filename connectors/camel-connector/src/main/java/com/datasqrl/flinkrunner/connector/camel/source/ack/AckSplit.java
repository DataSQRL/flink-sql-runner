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

import com.datasqrl.flinkrunner.connector.camel.source.CamelSplitEnumerator;
import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The single split of an ack-mode source. The source system tracks delivery, so the split carries
 * no read position: unacknowledged messages are redelivered by the system after a restore.
 */
public record AckSplit(String splitId) implements SourceSplit {

  static AckSplit initial() {
    return new AckSplit(CamelSplitEnumerator.SPLIT_ID);
  }
}
