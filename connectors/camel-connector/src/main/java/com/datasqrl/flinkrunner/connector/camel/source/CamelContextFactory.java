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

import com.datasqrl.flinkrunner.camel.Bind;
import com.datasqrl.flinkrunner.connector.camel.source.CamelClasspath.MissingComponentException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Component;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.PropertyBindingSupport;
import org.apache.camel.util.URISupport;
import org.apache.flink.annotation.Internal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates the CamelContext of one source reader: the source's {@link Bind} beans in its registry,
 * the component options on their components. The checks of the bind methods and the option keys are
 * static, so planning runs the same ones.
 */
@Internal
public final class CamelContextFactory {

  private static final Logger LOG = LoggerFactory.getLogger(CamelContextFactory.class);

  private static final char COMPONENT_SEPARATOR = '.';

  private final ClassLoader userClassLoader;
  private final Object source;
  private final Map<String, String> componentOptions;

  /**
   * @param userClassLoader the job's classloader, which Camel discovers components through
   * @param source the user's source, whose {@link Bind} methods are bound in Camel's registry
   * @param componentOptions Camel component options, keyed {@code <component>.<option>}
   */
  public CamelContextFactory(
      ClassLoader userClassLoader, Object source, Map<String, String> componentOptions) {
    this.userClassLoader = userClassLoader;
    this.source = source;
    this.componentOptions = componentOptions;
  }

  /**
   * A started context. An unknown component option fails with its name. A context that fails to
   * start is closed, so a retry doesn't leave its threads and connections behind.
   */
  public CamelContext start() {
    DefaultCamelContext camel = new DefaultCamelContext();
    try {
      // Components are discovered through the job's classloader, not Flink's.
      camel.setApplicationContextClassLoader(userClassLoader);
      // Beans and component options must be in place before components start: some, such as
      // salesforce, log in when they start.
      camel.init();
      bindBeans(camel);
      configureComponents(camel);
      camel.start();
    } catch (RuntimeException e) {
      try {
        camel.close();
      } catch (Exception closeFailure) {
        e.addSuppressed(closeFailure);
      }
      throw e;
    }
    LOG.info("Started CamelContext {}", camel.getName());
    return camel;
  }

  /**
   * The source class's {@link Bind} methods by the name each binds.
   *
   * @throws IllegalArgumentException if a method takes arguments, or two bind the same name
   */
  public static Map<String, Method> bindMethods(Class<?> sourceClass) {
    Map<String, Method> methods = new LinkedHashMap<>();
    for (Method method : sourceClass.getMethods()) {
      Bind bind = method.getAnnotation(Bind.class);
      if (bind == null) {
        continue;
      }
      if (method.getParameterCount() != 0) {
        throw new IllegalArgumentException("@Bind method " + method + " must take no arguments");
      }
      if (methods.putIfAbsent(bind.value(), method) != null) {
        throw new IllegalArgumentException(
            "@Bind(\"" + bind.value() + "\") is on more than one method, including " + method);
      }
    }
    return methods;
  }

  /**
   * The component options grouped by component: the name before a key's first dot.
   *
   * @throws IllegalArgumentException if a key is not {@code <component>.<option>}
   */
  public static Map<String, Map<String, Object>> optionsByComponent(
      Map<String, String> componentOptions) {
    Map<String, Map<String, Object>> optionsByComponent = new HashMap<>();
    componentOptions.forEach(
        (key, value) -> {
          int separator = key.indexOf(COMPONENT_SEPARATOR);
          if (separator <= 0 || separator == key.length() - 1) {
            throw new IllegalArgumentException(
                "Component option '" + key + "' must be <component>.<option>");
          }
          optionsByComponent
              .computeIfAbsent(key.substring(0, separator), component -> new HashMap<>())
              .put(key.substring(separator + 1), value);
        });
    return optionsByComponent;
  }

  /** Fails for good when no component serves the URI's scheme, rather than as a failed fetch. */
  public static void requireComponent(CamelContext camel, String uri) {
    String resolved = camel.resolvePropertyPlaceholders(uri);
    CamelClasspath.scheme(resolved)
        .filter(scheme -> camel.getComponent(scheme) == null)
        .ifPresent(
            scheme -> {
              throw new MissingComponentException(
                  scheme, "endpoint '" + URISupport.sanitizeUri(resolved) + "'");
            });
  }

  private void bindBeans(CamelContext camel) {
    bindMethods(source.getClass())
        .forEach(
            (name, method) -> {
              try {
                camel.getRegistry().bind(name, method.invoke(source));
              } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("@Bind method " + method + " failed", e);
              }
            });
  }

  private void configureComponents(CamelContext camel) {
    optionsByComponent(componentOptions)
        .forEach(
            (name, options) -> {
              Component component = camel.getComponent(name);
              if (component == null) {
                throw new MissingComponentException(name, "component options '" + name + ".*'");
              }
              PropertyBindingSupport.build()
                  .withCamelContext(camel)
                  .withTarget(component)
                  .withProperties(options)
                  .withMandatory(true)
                  .withRemoveParameters(false)
                  .bind();
            });
  }
}
