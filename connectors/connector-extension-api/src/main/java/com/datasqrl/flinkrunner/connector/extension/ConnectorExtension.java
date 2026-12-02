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

/**
 * What a jar outside of flink-sql-runner implements to add behavior to one of its connectors. Each
 * connector declares its own hook interface that extends this one, with the methods it calls and an
 * {@code API_VERSION} constant.
 *
 * <p>The connector finds the implementation with {@link ConnectorExtensions#find}, so the jar lists
 * it in {@code META-INF/services} under the name of the hook interface, and has to be in Flink's
 * {@code lib/} directory or a subdirectory of it. One jar may implement the hooks of several
 * connectors. At most one implementation of a hook may be present.
 */
public interface ConnectorExtension {

  /**
   * Implement as {@code return API_VERSION;}, with the constant of the hook interface. The compiler
   * inlines the constant, so this reports the version the extension was built against, and the
   * connector rejects any other.
   */
  int apiVersion();
}
