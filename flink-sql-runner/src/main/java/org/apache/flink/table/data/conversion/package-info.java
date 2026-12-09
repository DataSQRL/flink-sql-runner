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
 * Patched copy of {@link ArrayObjectArrayConverter} from Flink 2.3.1 that fixes the
 * ClassCastException of FLINK-29547, until the fix is released upstream.
 *
 * <p>For elements that are their own internal type, such as {@code Integer} or {@code Long}, {@code
 * toExternal} returns the array that backs a {@code GenericArrayData}. The built-in array
 * functions, such as {@code ARRAY_SORT} and {@code ARRAY_DISTINCT}, back theirs with an {@code
 * Object[]}, and the generated code that passes it to a function, such as {@code to_jsonb}, casts
 * it to {@code Integer[]}. The copy returns the backing array only if it is an array of the element
 * class or a subclass, as before, and copies the elements into an array of the element class
 * otherwise.
 *
 * <p>The image loads {@code flink-table-runtime} before {@code sql-runner.uber.jar}, so the copy in
 * the uber JAR never loads. The build repackages the {@code flink-table-runtime} JAR with the
 * patched classes, and the image replaces the original JAR with it.
 *
 * @see <a href="https://issues.apache.org/jira/browse/FLINK-29547">FLINK-29547</a>
 */
package org.apache.flink.table.data.conversion;
