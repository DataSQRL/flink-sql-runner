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
package com.datasqrl.flinkrunner.connector.duckdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.ServiceConfigurationError;
import org.junit.jupiter.api.Test;

class DuckDbQueryExtensionsTest {

  @Test
  void givenNoExtension_whenSelected_thenNoneIsUsed() {
    assertThat(DuckDbQueryExtensions.select(List.of())).isNull();
  }

  @Test
  void givenOneExtensionOfTheCurrentVersion_whenSelected_thenItIsUsed() {
    var extension = new VersionedExtension(DuckDbQueryExtension.API_VERSION);

    assertThat(DuckDbQueryExtensions.select(List.of(extension))).isEqualTo(extension);
  }

  @Test
  void givenExtensionOfAnotherVersion_whenSelected_thenRejected() {
    assertThatThrownBy(() -> DuckDbQueryExtensions.select(List.of(new VersionedExtension(99))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("built for extension API version 99")
        .hasMessageContaining("same release as flink-sql-runner");
  }

  @Test
  void givenSeveralExtensions_whenSelected_thenRejected() {
    var one = new VersionedExtension(DuckDbQueryExtension.API_VERSION);
    var two = new VersionedExtension(DuckDbQueryExtension.API_VERSION);

    assertThatThrownBy(() -> DuckDbQueryExtensions.select(List.of(one, two)))
        .hasMessageContaining("Found 2 DuckDB query extensions");
  }

  @Test
  void givenExtensionThatCannotBeLoaded_whenSelected_thenErrorIsReported() {
    Iterable<DuckDbQueryExtension> broken =
        () -> {
          throw new ServiceConfigurationError("Provider x could not be instantiated");
        };

    assertThatThrownBy(() -> DuckDbQueryExtensions.select(broken))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Provider x could not be instantiated");
  }

  @Test
  void givenConnectorClassPath_whenExtensionIsLookedUp_thenNoneIsFound() {
    assertThat(DuckDbQueryExtensions.get()).isEmpty();
  }

  private record VersionedExtension(int apiVersion) implements DuckDbQueryExtension {
    @Override
    public Session open(Database database) {
      return new Session() {};
    }
  }
}
