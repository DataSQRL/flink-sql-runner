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
package com.datasqrl.flinkrunner.connector.extension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.List;
import java.util.ServiceConfigurationError;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

class ConnectorExtensionsTest {

  private static final int API_VERSION = 3;

  @Test
  void givenNoExtension_whenSelected_thenNoneIsUsed() {
    assertThat(ConnectorExtensions.select(Hook.class, API_VERSION, List.of())).isNull();
  }

  @Test
  void givenOneExtensionOfTheCurrentVersion_whenSelected_thenItIsUsed() {
    var extension = new VersionedHook(API_VERSION);

    assertThat(ConnectorExtensions.select(Hook.class, API_VERSION, List.<Hook>of(extension)))
        .isEqualTo(extension);
  }

  @Test
  void givenExtensionOfAnotherVersion_whenSelected_thenRejected() {
    assertThatThrownBy(
            () ->
                ConnectorExtensions.select(
                    Hook.class, API_VERSION, List.<Hook>of(new VersionedHook(99))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The Hook " + VersionedHook.class.getName())
        .hasMessageContaining("built for extension API version 99")
        .hasMessageContaining("the connector has version 3")
        .hasMessageContaining("same release as flink-sql-runner");
  }

  @Test
  void givenSeveralExtensions_whenSelected_thenRejected() {
    var one = new VersionedHook(API_VERSION);
    var two = new VersionedHook(API_VERSION);

    assertThatThrownBy(
            () -> ConnectorExtensions.select(Hook.class, API_VERSION, List.<Hook>of(one, two)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Found 2 implementations of Hook");
  }

  @Test
  void givenExtensionThatCannotBeLoaded_whenSelected_thenErrorIsReported() {
    Iterable<Hook> broken =
        () -> {
          throw new ServiceConfigurationError("Provider x could not be instantiated");
        };

    assertThatThrownBy(() -> ConnectorExtensions.select(Hook.class, API_VERSION, broken))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Loading the Hook failed")
        .hasMessageContaining("Provider x could not be instantiated");
  }

  @Test
  void givenHookWithoutServiceFile_whenFound_thenEmpty() {
    assertThat(ConnectorExtensions.find(Hook.class, API_VERSION)).isEmpty();
  }

  @Test
  void givenHookWithServiceFile_whenFoundTwice_thenTheSameExtensionIsReturned() {
    var first = ConnectorExtensions.find(RegisteredHook.class, RegisteredHook.API_VERSION);
    var second = ConnectorExtensions.find(RegisteredHook.class, RegisteredHook.API_VERSION);

    assertThat(first).containsInstanceOf(RegisteredExtension.class);
    assertThat(second.orElseThrow()).isSameAs(first.orElseThrow());
  }

  @Test
  void givenRegisteredExtensionOfAnotherVersion_whenFound_thenRejectedOnEveryCall() {
    for (int call = 0; call < 2; call++) {
      assertThatThrownBy(() -> ConnectorExtensions.find(OutdatedHook.class, 2))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("built for extension API version 1");
    }
  }

  @Test
  void givenEnterpriseOptions_whenWarned_thenTheyAreNamedInOrder() {
    var log = mock(Logger.class);

    ConnectorExtensions.warnIgnoredOptions(log, List.of("query.timeout", "aws.region"));

    verify(log)
        .warn(contains("need the DataSQRL Enterprise extension"), contains("aws.region, query.t"));
  }

  @Test
  void givenNoEnterpriseOptions_whenWarned_thenNothingIsLogged() {
    var log = mock(Logger.class);

    ConnectorExtensions.warnIgnoredOptions(log, List.of());

    verifyNoInteractions(log);
  }

  /** A hook that no service file names. */
  interface Hook extends ConnectorExtension {}

  private record VersionedHook(int apiVersion) implements Hook {}

  /** A hook that the test resources register {@link RegisteredExtension} for. */
  public interface RegisteredHook extends ConnectorExtension {
    int API_VERSION = 7;
  }

  public static final class RegisteredExtension implements RegisteredHook {
    @Override
    public int apiVersion() {
      return API_VERSION;
    }
  }

  /** A hook whose registered extension reports version 1. */
  public interface OutdatedHook extends ConnectorExtension {}

  public static final class OutdatedExtension implements OutdatedHook {
    @Override
    public int apiVersion() {
      return 1;
    }
  }
}
