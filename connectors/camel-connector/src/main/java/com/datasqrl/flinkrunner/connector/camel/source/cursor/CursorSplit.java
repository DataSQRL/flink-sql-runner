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
package com.datasqrl.flinkrunner.connector.camel.source.cursor;

import com.datasqrl.flinkrunner.connector.camel.source.CamelSplitEnumerator;
import com.datasqrl.flinkrunner.connector.camel.source.polling.PollClock;
import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The single split of a cursor-mode source: the position of the last emitted record, plus the
 * timestamps that keep T monotonic and let a restore re-run a poll in progress with the same T.
 *
 * @param position the position of the last emitted record, or {@code null} before the first
 * @param lastT the timestamp of the last completed poll, or {@link PollClock#NONE}
 * @param unitT the timestamp of the poll in progress, or {@link PollClock#NONE}
 */
public record CursorSplit<POS>(String splitId, POS position, long lastT, long unitT)
    implements SourceSplit {

  static <POS> CursorSplit<POS> initial() {
    return new CursorSplit<>(CamelSplitEnumerator.SPLIT_ID, null, PollClock.NONE, PollClock.NONE);
  }
}
