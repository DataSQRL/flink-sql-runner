/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Patched copy of {@link MiniBatchStreamingJoinOperator} from Flink 2.3.1 that fixes FLINK-41747,
 * until the fix is released upstream.
 *
 * <p>{@code close()} clears the mini-batch buffers only if {@code open()} created them. Flink also
 * closes the operators it never opened when a task fails or is cancelled, and an exception there
 * shuts down the TaskManager.
 *
 * <p>The image loads {@code flink-table-runtime} before {@code sql-runner.uber.jar}, so the copy in
 * the uber JAR never loads. The build repackages the {@code flink-table-runtime} JAR with the
 * patched classes, and the image replaces the original JAR with it.
 *
 * @see <a href="https://issues.apache.org/jira/browse/FLINK-41747">FLINK-41747</a>
 */
package org.apache.flink.table.runtime.operators.join.stream;
