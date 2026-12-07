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
package com.datasqrl.flinkrunner.connector.camel.table;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Optional;

/** Reflection on the types a source class gives its contract and its record's components. */
final class JavaTypes {

  private JavaTypes() {}

  /**
   * The class of a type that is a class or a parameterized class, such as {@code List} for {@code
   * List<String>}. Empty for a type variable, a wildcard or a generic array.
   */
  static Optional<Class<?>> rawClass(Type type) {
    if (type instanceof Class<?> plain) {
      return Optional.of(plain);
    }
    if (type instanceof ParameterizedType parameterized) {
      return Optional.of((Class<?>) parameterized.getRawType());
    }
    return Optional.empty();
  }
}
