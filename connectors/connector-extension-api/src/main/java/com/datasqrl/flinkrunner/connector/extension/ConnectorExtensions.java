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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds the {@link ConnectorExtension} of a connector, once per JVM and hook interface.
 *
 * <p>It looks in the class loader of the hook interface. In the runner image that is the class
 * loader of Flink's {@code lib/} directory, so an extension in the job jar is not found.
 */
public final class ConnectorExtensions {

  private static final Logger LOG = LoggerFactory.getLogger(ConnectorExtensions.class);

  // Per hook interface. A ClassValue lets go of its value when the class loader of the interface
  // is unloaded, which a static map keyed by the interface would prevent.
  private static final ClassValue<Lookup> LOOKUPS =
      new ClassValue<>() {
        @Override
        protected Lookup computeValue(Class<?> type) {
          return new Lookup();
        }
      };

  private ConnectorExtensions() {}

  /**
   * The extension that implements a hook interface, or empty when there is none.
   *
   * @param type the hook interface of the connector
   * @param apiVersion the {@code API_VERSION} of the hook interface in this build
   * @throws IllegalStateException when the extension cannot be loaded, there are several, or it was
   *     built for another API version
   */
  public static <T extends ConnectorExtension> Optional<T> find(Class<T> type, int apiVersion) {
    var lookup = LOOKUPS.get(type);
    synchronized (lookup) {
      if (!lookup.done) {
        var extension = select(type, apiVersion, ServiceLoader.load(type, type.getClassLoader()));
        if (extension != null) {
          LOG.info("Using {} {}", type.getSimpleName(), extension.getClass().getName());
        }
        lookup.extension = extension;
        lookup.done = true;
      }
      return Optional.ofNullable(type.cast(lookup.extension));
    }
  }

  /**
   * Warns that the enterprise options a table sets have no effect, because the connector has no
   * extension. Logs nothing when the table sets none.
   *
   * @param log the logger of the connector, so that the warning names it
   * @param options the keys of the enterprise options that the table sets
   */
  public static void warnIgnoredOptions(Logger log, Collection<String> options) {
    if (options.isEmpty()) {
      return;
    }
    log.warn(
        "The enterprise options {} need the DataSQRL Enterprise extension, which is not on the"
            + " class path. They have no effect.",
        String.join(", ", new TreeSet<>(options)));
  }

  // Package-private for the test, which passes the candidates itself.
  @Nullable
  static <T extends ConnectorExtension> T select(
      Class<T> type, int apiVersion, Iterable<T> candidates) {
    var name = type.getSimpleName();
    var found = new ArrayList<T>();
    try {
      for (var candidate : candidates) {
        found.add(candidate);
      }
    } catch (ServiceConfigurationError | LinkageError e) {
      throw new IllegalStateException(
          "Loading the "
              + name
              + " failed. It has to be built for the same flink-sql-runner version as the"
              + " connector: "
              + e.getMessage(),
          e);
    }
    if (found.size() > 1) {
      throw new IllegalStateException(
          "Found "
              + found.size()
              + " implementations of "
              + name
              + ", but at most one is supported: "
              + found.stream().map(extension -> extension.getClass().getName()).toList());
    }
    if (found.isEmpty()) {
      return null;
    }
    var extension = found.get(0);
    var version = extension.apiVersion();
    if (version != apiVersion) {
      throw new IllegalStateException(
          "The "
              + name
              + " "
              + extension.getClass().getName()
              + " is built for extension API version "
              + version
              + ", but the connector has version "
              + apiVersion
              + ". Use the extension jar of the same release as flink-sql-runner.");
    }
    return extension;
  }

  /** Guarded by itself. A lookup that failed is not done, so the next call fails the same way. */
  private static final class Lookup {
    private boolean done;
    @Nullable private ConnectorExtension extension;
  }
}
