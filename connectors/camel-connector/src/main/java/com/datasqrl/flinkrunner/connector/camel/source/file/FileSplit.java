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
package com.datasqrl.flinkrunner.connector.camel.source.file;

import com.datasqrl.flinkrunner.connector.camel.source.CamelSplitEnumerator;
import com.datasqrl.flinkrunner.connector.camel.source.polling.PollClock;
import java.util.Map;
import org.apache.flink.api.connector.source.SourceSplit;

/**
 * The single split of a file-mode source: the seen-set of file versions already read, plus what a
 * restore needs to re-read a half-emitted unit with the same timestamp.
 *
 * @param seen a file version ({@code path@mtime@size}, or {@code url@sha256:...}) mapped to the
 *     last time a listing contained it, see {@link SeenSet}
 * @param lastT the timestamp of the last completed unit, or {@link PollClock#NONE}
 * @param unitT the timestamp of the unit in progress, or {@link PollClock#NONE}
 * @param unitKey the version being read, for snapshot unit {@code file}; otherwise {@code null}
 * @param lastUnitRows the rows of the last completed unit, or {@link #NO_UNIT_ROWS}
 */
public record FileSplit(
    String splitId,
    Map<String, Long> seen,
    long lastT,
    long unitT,
    String unitKey,
    long lastUnitRows)
    implements SourceSplit {

  /** {@link #lastUnitRows} before any unit has completed. */
  static final long NO_UNIT_ROWS = -1;

  public FileSplit {
    seen = Map.copyOf(seen);
  }

  static FileSplit initial() {
    return new FileSplit(
        CamelSplitEnumerator.SPLIT_ID,
        Map.of(),
        PollClock.NONE,
        PollClock.NONE,
        null,
        NO_UNIT_ROWS);
  }

  @Override
  public String toString() {
    return "FileSplit{"
        + splitId
        + ", seen="
        + seen.size()
        + " versions, lastT="
        + lastT
        + ", unitT="
        + unitT
        + ", unitKey="
        + unitKey
        + "}";
  }
}
