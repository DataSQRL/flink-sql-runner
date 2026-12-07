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

import static org.assertj.core.api.Assertions.assertThat;

import com.datasqrl.flinkrunner.camel.Json;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;

class AckSplitReaderTest {

  @Test
  void givenMappedExchange_whenReleasingPayload_thenOnlyWhatTheAckNeedsStays() {
    Exchange exchange = new DefaultExchange(new DefaultCamelContext());
    exchange.getMessage().setBody("{\"id\": 1}");
    exchange.getMessage().setHeader("receiptHandle", "abc");
    exchange.setProperty("lockToken", "xyz");
    Json.body(exchange);

    AckSplitReader.releasePayload(exchange);

    assertThat(exchange.getMessage().getBody()).isNull();
    assertThat(exchange.getMessage().getHeader("receiptHandle")).isEqualTo("abc");
    assertThat(exchange.getProperties()).containsOnlyKeys("lockToken");
  }
}
