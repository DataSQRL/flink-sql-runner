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

import java.util.List;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.Gauge;

/**
 * What the sources of every mode share: one split, assigned to subtask 0 by a {@link
 * CamelSplitEnumerator}, so the source reads on a single subtask regardless of parallelism.
 */
@Internal
public abstract class CamelSource<R, SplitT extends SourceSplit>
    implements Source<R, SplitT, List<SplitT>>, ResultTypeQueryable<R> {

  private static final String CONSECUTIVE_FAILURES_METRIC = "numConsecutiveFetchFailures";

  private final TypeInformation<R> producedType;
  private final boolean bounded;

  protected CamelSource(TypeInformation<R> producedType, boolean bounded) {
    this.producedType = producedType;
    this.bounded = bounded;
  }

  /** The split a source starts with when nothing is restored. */
  protected abstract SplitT initialSplit();

  @Override
  public Boundedness getBoundedness() {
    return bounded ? Boundedness.BOUNDED : Boundedness.CONTINUOUS_UNBOUNDED;
  }

  @Override
  public SplitEnumerator<SplitT, List<SplitT>> createEnumerator(
      SplitEnumeratorContext<SplitT> enumContext) {
    return new CamelSplitEnumerator<>(enumContext, List.of(initialSplit()));
  }

  @Override
  public SplitEnumerator<SplitT, List<SplitT>> restoreEnumerator(
      SplitEnumeratorContext<SplitT> enumContext, List<SplitT> unassigned) {
    return new CamelSplitEnumerator<>(enumContext, unassigned);
  }

  @Override
  public SimpleVersionedSerializer<List<SplitT>> getEnumeratorCheckpointSerializer() {
    return new SplitListSerializer<>(getSplitSerializer());
  }

  @Override
  public TypeInformation<R> getProducedType() {
    return producedType;
  }

  /**
   * Creates the CamelContext of one reader, with Camel's components found on the job's classpath.
   */
  protected static CamelContextFactory contextFactory(
      Object source, SourceSettings<?, ?> settings, SourceReaderContext context) {
    return new CamelContextFactory(
        context.getUserCodeClassLoader().asClassLoader(), source, settings.componentOptions());
  }

  /** The fetch errors of one reader. The failures in a row are reported as a gauge. */
  protected static PollErrors pollErrors(
      String endpointUri, SourceSettings<?, ?> settings, SourceReaderContext context) {
    PollErrors pollErrors = new PollErrors(endpointUri, settings.retry());
    context
        .metricGroup()
        .gauge(CONSECUTIVE_FAILURES_METRIC, (Gauge<Integer>) pollErrors::consecutiveFailures);
    return pollErrors;
  }
}
