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
package com.datasqrl.flinkrunner.connector.camel.source.polling;

import java.io.Serializable;
import org.apache.flink.annotation.Internal;

/**
 * The polling options that cursor and file mode share. Shipped to the task managers.
 *
 * @param bounded whether the source finishes after one complete poll
 * @param rateLimitPerMinute max Camel calls per minute, or 0 for no limit
 */
@Internal
public record PollSettings(PollSchedule pollSchedule, boolean bounded, int rateLimitPerMinute)
    implements Serializable {}
