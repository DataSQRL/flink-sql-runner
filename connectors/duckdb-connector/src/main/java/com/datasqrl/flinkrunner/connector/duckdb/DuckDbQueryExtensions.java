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

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import javax.annotation.Nullable;
import org.apache.flink.annotation.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Finds the {@link DuckDbQueryExtension} on the class path, once per JVM. */
final class DuckDbQueryExtensions {

  private static final Logger LOG = LoggerFactory.getLogger(DuckDbQueryExtensions.class);

  private static boolean looked;
  private static DuckDbQueryExtension extension;

  private DuckDbQueryExtensions() {}

  /**
   * The extension, or empty when there is none.
   *
   * @throws IllegalStateException when the extension cannot be loaded, there are several, or it was
   *     built for another {@link DuckDbQueryExtension#API_VERSION}
   */
  static synchronized Optional<DuckDbQueryExtension> get() {
    if (!looked) {
      extension =
          select(
              ServiceLoader.load(
                  DuckDbQueryExtension.class, DuckDbQueryExtension.class.getClassLoader()));
      if (extension != null) {
        LOG.info("Using DuckDB query extension {}", extension.getClass().getName());
      }
      looked = true;
    }
    return Optional.ofNullable(extension);
  }

  @VisibleForTesting
  @Nullable
  static DuckDbQueryExtension select(Iterable<DuckDbQueryExtension> candidates) {
    var found = new ArrayList<DuckDbQueryExtension>();
    try {
      for (var candidate : candidates) {
        found.add(candidate);
      }
    } catch (ServiceConfigurationError | LinkageError e) {
      throw new IllegalStateException(
          "Loading the DuckDB query extension failed. It has to be built for the same"
              + " flink-sql-runner version as this connector: "
              + e.getMessage(),
          e);
    }
    if (found.size() > 1) {
      throw new IllegalStateException(
          "Found "
              + found.size()
              + " DuckDB query extensions, but at most one is supported: "
              + found.stream().map(extension -> extension.getClass().getName()).toList());
    }
    if (found.isEmpty()) {
      return null;
    }
    return getExtension(found);
  }

  private static DuckDbQueryExtension getExtension(List<DuckDbQueryExtension> found) {
    var extension = found.get(0);
    var version = extension.apiVersion();
    if (version != DuckDbQueryExtension.API_VERSION) {
      throw new IllegalStateException(
          "The DuckDB query extension "
              + extension.getClass().getName()
              + " is built for extension API version "
              + version
              + ", but this connector has version "
              + DuckDbQueryExtension.API_VERSION
              + ". Use the extension jar of the same release as flink-sql-runner.");
    }
    return extension;
  }
}
