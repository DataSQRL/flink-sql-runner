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
package org.apache.flink.streaming.connectors.kafka.table;

import org.apache.flink.streaming.connectors.kafka.table.SafeUpsertKafkaDynamicTableFactory.DecodingFormatWrapper;
import org.apache.flink.table.connector.format.DecodingFormat;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Tests the changelog mode {@link SafeUpsertKafkaDynamicTableFactory} declares for its source. */
class SafeUpsertKafkaDynamicTableFactoryTest {

    @Test
    @SuppressWarnings("unchecked")
    void shouldDeclareKeyOnlyDeletesForSource() {
        // A tombstone becomes a DELETE row with only the key fields set (FLINK-41533).
        var format = new DecodingFormatWrapper(mock(DecodingFormat.class));

        assertThat(format.getChangelogMode().keyOnlyDeletes()).isTrue();
    }
}
