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
package com.datasqrl.flinkrunner;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.utility.DockerImageName;

/**
 * The DuckDB extensions that the image ships load in a job of the duckdb-query connector, in a
 * container without internet access: the files are there for this DuckDB version and platform,
 * DuckDB accepts them, and the connector finds them.
 */
class DuckDbExtensionsIT {

  private static final List<String> EXTENSIONS = List.of("iceberg", "avro", "httpfs", "aws");

  @Test
  @SuppressWarnings("resource")
  void givenImageWithoutInternetAccess_whenJobUsesDuckDbExtensions_thenTheyLoad() throws Exception {
    // An internal network has no route out. Without any network, the container cannot resolve
    // its own host name and Flink does not start.
    try (var internal =
            Network.builder().createNetworkCmdModifier(cmd -> cmd.withInternal(true)).build();
        var flink =
            new GenericContainer<>(DockerImageName.parse("flink-sql-runner"))
                .withNetwork(internal)
                .withFileSystemBind("target/test-classes/sql", "/it/sqlfile", BindMode.READ_ONLY)
                .withCommand("bash", "-c", "bin/start-cluster.sh && tail -f /dev/null")) {
      flink.start();
      await()
          .atMost(100, SECONDS)
          .pollInterval(500, MILLISECONDS)
          .until(
              () ->
                  flink
                      .execInContainer("curl", "-sf", "localhost:8081/taskmanagers")
                      .getStdout()
                      .contains("\"id\""));

      var run =
          flink.execInContainer("sql-runner", "--sqlfile", "/it/sqlfile/duckdb_extensions.sql");
      assertThat(run.getStderr())
          .doesNotContain("The program finished with the following exception:");
      assertThat(run.getStdout()).contains("Job has been submitted with JobID");

      await()
          .atMost(60, SECONDS)
          .pollInterval(500, MILLISECONDS)
          .untilAsserted(
              () -> {
                var printed =
                    flink
                        .execInContainer(
                            "bash", "-c", "cat /opt/flink/log/*taskexecutor*.out 2>/dev/null")
                        .getStdout();
                assertThat(EXTENSIONS)
                    .allSatisfy(
                        extension ->
                            assertThat(printed)
                                .contains(
                                    "duckdb-extension> +I["
                                        + extension
                                        + ", /opt/duckdb_extensions/"));
              });
    }
  }
}
