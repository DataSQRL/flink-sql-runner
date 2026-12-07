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

import java.util.Map;
import org.apache.camel.Component;
import org.apache.camel.Consumer;
import org.apache.camel.Endpoint;
import org.apache.camel.Processor;
import org.apache.camel.Producer;
import org.apache.camel.support.DefaultComponent;
import org.apache.camel.support.ScheduledPollConsumer;
import org.apache.camel.support.ScheduledPollEndpoint;

/**
 * A scheduled-poll component whose polls never find anything and whose endpoint polls rarely by
 * default, as a mail endpoint does.
 */
public final class IdlePollComponent extends DefaultComponent {

  static final long DEFAULT_DELAY_MS = 20_000;

  @Override
  protected Endpoint createEndpoint(String uri, String remaining, Map<String, Object> parameters) {
    return new IdlePollEndpoint(uri, this);
  }

  private static final class IdlePollEndpoint extends ScheduledPollEndpoint {

    IdlePollEndpoint(String uri, Component component) {
      super(uri, component);
      setDelay(DEFAULT_DELAY_MS);
    }

    @Override
    public Producer createProducer() {
      throw new UnsupportedOperationException("The idle poll component only consumes");
    }

    @Override
    public Consumer createConsumer(Processor processor) throws Exception {
      IdlePollConsumer consumer = new IdlePollConsumer(this, processor);
      configureConsumer(consumer);
      return consumer;
    }
  }

  private static final class IdlePollConsumer extends ScheduledPollConsumer {

    IdlePollConsumer(Endpoint endpoint, Processor processor) {
      super(endpoint, processor);
    }

    @Override
    protected int poll() {
      return 0;
    }
  }
}
