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
package com.datasqrl.flinkrunner.connector.postgresql.jdbc;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Adds pgjdbc connection defaults that let a sink fail over: only write to a primary, detect dead
 * peers and bound how long a connect or a read may hang. Parameters already in the URL win.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class SqrlPostgresUrl {

  private static final String POSTGRES_PREFIX = "jdbc:postgresql:";

  static final Map<String, String> SINK_DEFAULTS = defaults();

  private static Map<String, String> defaults() {
    var defaults = new LinkedHashMap<String, String>();
    defaults.put("targetServerType", "primary");
    defaults.put("tcpKeepAlive", "true");
    defaults.put("connectTimeout", "10");
    defaults.put("socketTimeout", "900");
    return defaults;
  }

  public static String withSinkDefaults(String url) {
    if (!url.startsWith(POSTGRES_PREFIX)) {
      return url;
    }
    var queryStart = url.indexOf('?');
    var query = queryStart < 0 ? "" : url.substring(queryStart + 1);
    var present =
        Arrays.stream(query.split("&"))
            .map(param -> param.split("=", 2)[0])
            .collect(Collectors.toSet());
    var missing =
        SINK_DEFAULTS.entrySet().stream()
            .filter(e -> !present.contains(e.getKey()))
            .map(e -> e.getKey() + "=" + e.getValue())
            .collect(Collectors.joining("&"));
    if (missing.isEmpty()) {
      return url;
    }
    if (queryStart < 0) {
      return url + "?" + missing;
    }
    return query.isEmpty() || url.endsWith("&") ? url + missing : url + "&" + missing;
  }
}
