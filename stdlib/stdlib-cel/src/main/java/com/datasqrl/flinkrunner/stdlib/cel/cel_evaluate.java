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
package com.datasqrl.flinkrunner.stdlib.cel;

import static org.apache.flink.table.types.inference.StaticArgumentTrait.REQUIRE_FULL_DELETE;
import static org.apache.flink.table.types.inference.StaticArgumentTrait.REQUIRE_UPDATE_BEFORE;
import static org.apache.flink.table.types.inference.StaticArgumentTrait.ROW_SEMANTIC_TABLE;
import static org.apache.flink.table.types.inference.StaticArgumentTrait.SUPPORT_UPDATES;

import com.google.auto.service.AutoService;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.functions.ChangelogFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ProcessTableFunction;
import org.apache.flink.table.functions.SpecializedFunction;
import org.apache.flink.table.functions.UserDefinedFunction;
import org.apache.flink.table.types.inference.StaticArgument;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.types.ColumnList;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;

/**
 * Evaluates the CEL policy of each row against the same row and appends the result.
 *
 * <pre>{@code
 * SELECT * FROM cel_evaluate(
 *   input       => TABLE readings_with_policy,
 *   policy      => DESCRIPTOR(policy),
 *   output_type => 'STRING',
 *   on_time     => DESCRIPTOR(event_time))
 * }</pre>
 *
 * <p>The policy column holds a CEL expression, for example {@code temp > 80 && status == "ACTIVE"}
 * or {@code temp > 80 ? "too hot" : "ok"}. Every other input column is a CEL variable of the same
 * name, typed from its Flink type during planning (see {@link CelTypeMapping}).
 *
 * <p>The optional {@code output_type} argument is a string literal with the Flink type of the
 * policy result, for example {@code 'STRING'} or {@code 'MAP<STRING, STRING>'}. The default is
 * {@code 'BOOLEAN'}. A policy whose result has another type fails to compile. The output is the
 * input columns, followed by {@code cel_output} of the output type and {@code cel_error STRING}:
 *
 * <ul>
 *   <li>The policy returns a value: {@code cel_output} is that value, {@code cel_error} is NULL.
 *   <li>The policy fails to compile or to evaluate: {@code cel_output} is NULL, {@code cel_error}
 *       holds the reason. The job continues.
 *   <li>The policy is NULL: both columns are NULL.
 * </ul>
 *
 * <p>The input is a table with row semantics, so rows are not shuffled by key. The function is
 * stateless and time-transparent: it emits exactly one row per input row, never registers timers
 * and never reads the clock, so event time passes through the framework's {@code on_time} / {@code
 * rowtime} mechanism unchanged.
 *
 * <p>The input can also be a table that changes, for example an aggregate or a CDC table. Each
 * output row then has the change kind of its input row, so the output is a retraction changelog
 * that holds the policy result of the current rows. An insert-only input gives an insert-only
 * output. The framework allows {@code on_time} only for an insert-only input.
 */
@Slf4j
@AutoService(ProcessTableFunction.class)
public class cel_evaluate extends ProcessTableFunction<Row>
    implements SpecializedFunction, ChangelogFunction {

  private static final long serialVersionUID = 1L;

  /** The position of the {@code input} table argument in the call. */
  private static final int INPUT_TABLE_POSITION = 0;

  /** The warnings about unreadable columns that this JVM already logged. */
  private static final Set<String> LOGGED_UNREADABLE_COLUMN_WARNINGS =
      ConcurrentHashMap.newKeySet();

  /**
   * The validated call; null until the planner specializes the function for a concrete call.
   *
   * <p>The field is transient so that the unspecialized function counts as stateless, which a
   * compiled plan requires to serialize it by class name. That is lossless, because the planner
   * specializes the function again when it restores the plan. The specialized instance still
   * carries the plan to the task managers, see {@link #writeObject(ObjectOutputStream)}.
   */
  private transient CelEvaluatePlan plan;

  private transient PolicyEvaluator policyEvaluator;

  public cel_evaluate() {
    this(null);
  }

  cel_evaluate(CelEvaluatePlan plan) {
    this.plan = plan;
  }

  /**
   * The function copies the input columns into each output row itself. The framework passes columns
   * through only for an insert-only function, and this function also emits updates and deletes.
   *
   * <p>A function with row semantics cannot emit upserts, because it has no key. So the input must
   * show each update as an {@code UPDATE_BEFORE} and {@code UPDATE_AFTER} pair, and each delete
   * with all its columns. Then each output row that removes a row matches the earlier output row
   * exactly.
   */
  @Override
  public TypeInference getTypeInference(DataTypeFactory typeFactory) {
    return TypeInference.newBuilder()
        .staticArguments(
            StaticArgument.table(
                "input",
                Row.class,
                false,
                EnumSet.of(
                    ROW_SEMANTIC_TABLE,
                    SUPPORT_UPDATES,
                    REQUIRE_UPDATE_BEFORE,
                    REQUIRE_FULL_DELETE)),
            StaticArgument.scalar("policy", DataTypes.DESCRIPTOR(), false),
            StaticArgument.scalar("output_type", DataTypes.STRING(), true))
        .outputTypeStrategy(
            callContext -> {
              var callPlan = CelEvaluatePlan.fromCallContext(callContext);
              warnOnceAboutUnreadableColumns(callPlan);
              return Optional.of(callPlan.outputDataType());
            })
        .build();
  }

  @Override
  public UserDefinedFunction specialize(SpecializedContext context) {
    return new cel_evaluate(CelEvaluatePlan.fromCallContext(context.getCallContext()));
  }

  /**
   * An insert-only input gives an insert-only output. Any other input gives inserts, updates with
   * their {@code UPDATE_BEFORE} rows, and deletes, each with the change kind of its input row.
   */
  @Override
  public ChangelogMode getChangelogMode(ChangelogContext changelogContext) {
    return changelogContext.getTableChangelogMode(INPUT_TABLE_POSITION).containsOnly(RowKind.INSERT)
        ? ChangelogMode.insertOnly()
        : ChangelogMode.all();
  }

  /**
   * Tells the user during planning which columns no policy can read, before a policy fails on them
   * at runtime.
   *
   * <p>Type inference is the only planning step that also runs when SQRL compiles a plan, but it
   * runs several times for one call. So each warning is logged once per JVM.
   */
  private static void warnOnceAboutUnreadableColumns(CelEvaluatePlan callPlan) {
    var unsupportedColumnTypes = callPlan.getUnsupportedColumnTypes();
    if (!unsupportedColumnTypes.isEmpty()) {
      var unsupportedColumns =
          unsupportedColumnTypes.entrySet().stream()
              .map(column -> "%s (%s)".formatted(column.getKey(), column.getValue()))
              .collect(Collectors.joining(", "));
      warnOnce(
          "cel_evaluate: policies cannot read these columns, because CEL has no type for them: %s."
                  .formatted(unsupportedColumns)
              + " Convert them in SQL before cel_evaluate to make them readable.");
    }

    var nonIdentifierColumnNames = callPlan.getNonIdentifierColumnNames();
    if (!nonIdentifierColumnNames.isEmpty()) {
      warnOnce(
          "cel_evaluate: policies cannot read these columns, because their names are not CEL"
              + " identifiers: %s.".formatted(String.join(", ", nonIdentifierColumnNames))
              + " Rename them in SQL before cel_evaluate, for example `my-col` AS my_col.");
    }
  }

  private static void warnOnce(String warning) {
    if (LOGGED_UNREADABLE_COLUMN_WARNINGS.add(warning)) {
      log.warn(warning);
    }
  }

  @Override
  public void open(FunctionContext context) {
    open();
  }

  void open() {
    if (plan == null) {
      throw new IllegalStateException("cel_evaluate has not been specialized by the planner.");
    }
    policyEvaluator =
        new PolicyEvaluator(
            plan.getPolicyVariables(), plan.getUnsupportedColumnTypes(), plan.getOutputType());
  }

  /** Evaluates one row. The policy and output type arguments were already captured in the plan. */
  public void eval(Row input, ColumnList policy, String outputType) {
    collect(evaluate(input));
  }

  /**
   * Returns the input columns, followed by the policy result and the error, with the change kind of
   * the input row.
   */
  Row evaluate(Row input) {
    var policyText = (String) input.getField(plan.getPolicyColumnIndex());
    var policyResult = policyEvaluator.evaluate(policyText, input);
    var outputColumnIndex = input.getArity();
    var errorColumnIndex = outputColumnIndex + 1;
    var output = Row.withPositions(input.getKind(), errorColumnIndex + 1);
    for (var columnIndex = 0; columnIndex < outputColumnIndex; columnIndex++) {
      output.setField(columnIndex, input.getField(columnIndex));
    }
    output.setField(outputColumnIndex, policyResult.output());
    output.setField(errorColumnIndex, policyResult.error());
    return output;
  }

  private void writeObject(ObjectOutputStream out) throws IOException {
    out.defaultWriteObject();
    out.writeObject(plan);
  }

  private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
    in.defaultReadObject();
    plan = (CelEvaluatePlan) in.readObject();
  }
}
