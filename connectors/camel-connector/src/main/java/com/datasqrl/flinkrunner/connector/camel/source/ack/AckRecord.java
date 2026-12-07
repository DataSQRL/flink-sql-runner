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

import org.apache.camel.Exchange;

/**
 * What the ack fetcher hands to the emitter: a received exchange with its mapped value, or the
 * start or end of a poll. The value is {@code null} when the mapper dropped the record or failed on
 * it; the exchange is still acknowledged, and no longer has its body. The timestamp is the poll's,
 * shared by its records.
 */
record AckRecord<OUT>(Kind kind, OUT value, Exchange exchange, long timestamp) {

  enum Kind {
    POLL_START,
    RECORD,
    /** The endpoint answered the poll, with or without exchanges. */
    POLL_END
  }

  static <OUT> AckRecord<OUT> pollStart(long timestamp) {
    return new AckRecord<>(Kind.POLL_START, null, null, timestamp);
  }

  static <OUT> AckRecord<OUT> record(OUT value, Exchange exchange, long timestamp) {
    return new AckRecord<>(Kind.RECORD, value, exchange, timestamp);
  }

  static <OUT> AckRecord<OUT> pollEnd(long timestamp) {
    return new AckRecord<>(Kind.POLL_END, null, null, timestamp);
  }
}
