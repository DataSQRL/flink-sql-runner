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

import java.io.Serializable;
import java.time.Duration;
import java.util.Map;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * What a source of any mode needs at runtime. Shipped to the task managers with the source.
 *
 * @param componentOptions Camel component options, keyed {@code <component>.<option>}
 * @param fetchTimeout how long one Camel receive waits, and the longest the fetcher blocks while
 *     idle or backing off
 * @param pollWatermarks whether the source emits watermarks at its units' timestamps
 */
@Internal
public record SourceSettings<OUT, R>(
    RecordConverter<OUT, R> converter,
    TypeInformation<R> producedType,
    Map<String, String> componentOptions,
    Duration fetchTimeout,
    boolean pollWatermarks,
    RetrySettings retry,
    RecordFailureHandler recordFailureHandler)
    implements Serializable {}
