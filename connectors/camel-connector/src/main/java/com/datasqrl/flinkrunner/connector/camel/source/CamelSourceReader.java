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

import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.connector.base.source.reader.RecordEmitter;
import org.apache.flink.connector.base.source.reader.SingleThreadMultiplexSourceReaderBase;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;

/**
 * The source reader of every mode: one fetcher thread reads the single split, and the reader owns
 * the {@link CamelRuntime}, which it closes after the fetcher.
 */
@Internal
public class CamelSourceReader<E, T, SplitT extends SourceSplit, StateT>
    extends SingleThreadMultiplexSourceReaderBase<E, T, SplitT, StateT> {

  private final CamelRuntime runtime;
  private final Function<SplitT, StateT> initialState;
  private final Function<StateT, SplitT> toSplit;

  /**
   * @param initialState the mutable state of an assigned split, which the emitter changes
   * @param toSplit the split a snapshot holds for that state
   */
  public CamelSourceReader(
      Supplier<SplitReader<E, SplitT>> splitReaderSupplier,
      RecordEmitter<E, T, StateT> emitter,
      CamelRuntime runtime,
      Function<SplitT, StateT> initialState,
      Function<StateT, SplitT> toSplit,
      SourceReaderContext context) {
    super(splitReaderSupplier, emitter, context.getConfiguration(), context);
    this.runtime = runtime;
    this.initialState = initialState;
    this.toSplit = toSplit;
  }

  protected CamelRuntime runtime() {
    return runtime;
  }

  @Override
  protected void onSplitFinished(Map<String, StateT> finishedSplitIds) {}

  @Override
  protected StateT initializedState(SplitT split) {
    return initialState.apply(split);
  }

  @Override
  protected SplitT toSplitType(String splitId, StateT splitState) {
    return toSplit.apply(splitState);
  }

  @Override
  public void close() throws Exception {
    try {
      super.close();
    } finally {
      runtime.close();
    }
  }
}
