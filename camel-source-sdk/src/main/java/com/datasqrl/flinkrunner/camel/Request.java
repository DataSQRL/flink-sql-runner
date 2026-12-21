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
package com.datasqrl.flinkrunner.camel;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A request a {@link CursorSource} sends through Camel: a producer endpoint URI plus an optional
 * body and headers. Queries belong in the body or headers, because real queries don't survive being
 * URL-encoded into an endpoint string.
 *
 * <pre>{@code
 * Request.to("salesforce:queryAll?rawPayload=true").body("SELECT Id FROM Account WHERE ...");
 * }</pre>
 *
 * <p>A request whose response is capped, such as a query with a LIMIT, declares the cap with {@link
 * #limit(int)}.
 */
public final class Request {

  /** {@link #limit()} of a request whose response holds everything it asked for. */
  public static final int NO_LIMIT = 0;

  private final String uri;
  private final Object body;
  private final Map<String, Object> headers;
  private final int limit;

  private Request(String uri, Object body, Map<String, Object> headers, int limit) {
    this.uri = Objects.requireNonNull(uri, "uri");
    this.body = body;
    this.headers = headers;
    this.limit = limit;
  }

  public static Request to(String uri) {
    return new Request(uri, null, Map.of(), NO_LIMIT);
  }

  /** A copy of this request with the given body. */
  public Request body(Object body) {
    return new Request(uri, body, headers, limit);
  }

  /**
   * A copy of this request that declares the most records its response can hold, such as the
   * query's LIMIT. A response that full may have cut records off, which only the next request
   * reads, from the position this one reached. So when a full response leaves the position where it
   * was, because {@code map} dropped or failed on every record or they all share the position, the
   * source fails instead of requesting the same records on every poll. Not for a response that
   * names its next page, which {@link CursorSource#next} follows.
   *
   * @throws IllegalArgumentException if {@code maxRecords} is not positive
   */
  public Request limit(int maxRecords) {
    if (maxRecords <= 0) {
      throw new IllegalArgumentException("limit must be positive, got " + maxRecords);
    }
    return new Request(uri, body, headers, maxRecords);
  }

  /** A copy of this request with the header added. */
  public Request header(String name, Object value) {
    Map<String, Object> copy = new LinkedHashMap<>(headers);
    copy.put(name, value);
    return new Request(uri, body, Collections.unmodifiableMap(copy), limit);
  }

  public String uri() {
    return uri;
  }

  public Object body() {
    return body;
  }

  public Map<String, Object> headers() {
    return headers;
  }

  /** The most records the response can hold, or {@link #NO_LIMIT}. */
  public int limit() {
    return limit;
  }

  @Override
  public String toString() {
    return "Request{" + uri + "}";
  }
}
