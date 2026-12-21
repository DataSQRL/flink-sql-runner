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
package com.datasqrl.flinkrunner.connector.camel.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.flinkrunner.camel.Bind;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelContextAware;
import org.junit.jupiter.api.Test;

class CamelContextFactoryTest {

  @Test
  void givenUnknownComponentOption_whenStarting_thenFailsAndTheContextIsClosed() {
    ContextAwareSource source = new ContextAwareSource();
    CamelContextFactory factory =
        new CamelContextFactory(
            getClass().getClassLoader(), source, Map.of("file.noSuchOption", "x"));

    assertThatThrownBy(factory::start).hasStackTraceContaining("noSuchOption");

    assertThat(source.bean.context).as("the context the bean was bound in").isNotNull();
    assertThat(source.bean.context.isStopped()).isTrue();
  }

  @Test
  void givenValidSource_whenStarting_thenTheContextIsStartedWithItsBeans() throws Exception {
    ContextAwareSource source = new ContextAwareSource();
    CamelContextFactory factory =
        new CamelContextFactory(getClass().getClassLoader(), source, Map.of());

    try (CamelContext context = factory.start()) {
      assertThat(context.isStarted()).isTrue();
      assertThat(context.getRegistry().lookupByName("aware")).isSameAs(source.bean);
    }
  }

  /** Binds a bean that Camel hands its context to, so the test can see what became of it. */
  public static final class ContextAwareSource {

    final ContextAwareBean bean = new ContextAwareBean();

    @Bind("aware")
    public ContextAwareBean aware() {
      return bean;
    }
  }

  public static final class ContextAwareBean implements CamelContextAware {

    CamelContext context;

    @Override
    public CamelContext getCamelContext() {
      return context;
    }

    @Override
    public void setCamelContext(CamelContext camelContext) {
      this.context = camelContext;
    }
  }
}
