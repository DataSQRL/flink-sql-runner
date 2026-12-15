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

import com.google.auto.service.AutoService;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.inference.InputTypeStrategies;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

/**
 * Checks a CEL policy without evaluating it: returns why the policy is invalid, or NULL when it is
 * valid. It has two forms.
 *
 * <pre>{@code
 * cel_check(policy, 'ROW<device STRING, temp INT, status STRING>')             -- strict
 * cel_check(policy, 'ROW<device STRING, temp INT, status STRING>', 'STRING')   -- strict
 * cel_check(policy)                                                            -- grammar only
 * }</pre>
 *
 * <p>Use it where a policy is submitted, so that a bad policy is rejected before it is in force,
 * not when {@link cel_evaluate} first evaluates it.
 *
 * <p><b>Strict form.</b> The second argument describes the columns that the policy will read in
 * {@code cel_evaluate}: each field of the ROW type is a policy variable of the same name and type.
 * So the check finds the same compile errors as {@code cel_evaluate}: a syntax error, an unknown
 * column, a type mismatch, a result of the wrong type and a column without a CEL type. The second
 * argument must be a string literal with a Flink ROW type. The optional third argument is the same
 * output type as the {@code output_type} argument of {@code cel_evaluate}, and the default is
 * {@code 'BOOLEAN'}. A missing or invalid type fails during planning.
 *
 * <p>The ROW type must have the same field types as the {@code cel_evaluate} input, also each
 * {@code NOT NULL} marker. CEL has no "nullable" flag like Flink has, so {@code INT} becomes {@code
 * wrapper(int)} and {@code INT NOT NULL} becomes {@code int}. If the markers differ, the two
 * functions compile a policy against different CEL types: with {@code ROW<temp INT>}, this function
 * accepts {@code temp == null}, but {@code cel_evaluate} rejects it for a {@code temp INT NOT NULL}
 * column.
 *
 * <p><b>Grammar-only form.</b> Checks only that the policy is valid CEL. It does not know the
 * columns, so it accepts a policy with an unknown column, a type mismatch or a wrong result type,
 * and that policy then fails on every row in {@code cel_evaluate}. Use it only where the columns
 * are not known when the policy is submitted.
 *
 * <p>A NULL policy returns NULL in both forms, so a NULL policy passes a {@code CHECK} constraint,
 * as in SQL.
 */
@AutoService(ScalarFunction.class)
public class cel_check extends ScalarFunction {

  private static final long serialVersionUID = 1L;

  static final int ARG_POLICY = 0;
  static final int ARG_VARIABLES_TYPE = 1;
  static final int ARG_OUTPUT_TYPE = 2;

  /** The two types of a strict check, which together give one {@link PolicyEvaluator}. */
  private record CheckTypes(String variablesType, String outputType) {}

  /** One evaluator for each pair of types. A call site uses literals, so this stays small. */
  private transient Map<CheckTypes, PolicyEvaluator> policyEvaluatorsByCheckTypes;

  /** Checks only the grammar of a policy. See the class documentation for what it misses. */
  public String eval(String policy) {
    return policy == null ? null : PolicyEvaluator.grammarError(policy);
  }

  /** Checks the grammar, the names, the types and a boolean result of a policy. */
  public String eval(String policy, String variablesType) {
    return eval(policy, variablesType, CelEvaluatePlan.DEFAULT_OUTPUT_TYPE);
  }

  /** Checks the grammar, the names, the types and the result type of a policy. */
  public String eval(String policy, String variablesType, String outputType) {
    if (policy == null) {
      return null;
    }

    if (policyEvaluatorsByCheckTypes == null) {
      policyEvaluatorsByCheckTypes = new HashMap<>();
    }
    var policyEvaluator =
        policyEvaluatorsByCheckTypes.computeIfAbsent(
            new CheckTypes(variablesType, outputType), cel_check::policyEvaluator);
    return policyEvaluator.compiledPolicy(policy).compileError();
  }

  private static PolicyEvaluator policyEvaluator(CheckTypes checkTypes) {
    var variablesRowType = variablesRowType(checkTypes.variablesType());
    return new PolicyEvaluator(
        CelEvaluatePlan.policyVariables(variablesRowType, CelEvaluatePlan.NO_POLICY_COLUMN),
        CelEvaluatePlan.unsupportedColumnTypes(variablesRowType),
        CelEvaluatePlan.parseOutputType(checkTypes.outputType(), "cel_check"));
  }

  @Override
  public TypeInference getTypeInference(DataTypeFactory typeFactory) {
    return TypeInference.newBuilder()
        .inputTypeStrategy(
            InputTypeStrategies.or(
                InputTypeStrategies.sequence(InputTypeStrategies.explicit(DataTypes.STRING())),
                InputTypeStrategies.sequence(
                    InputTypeStrategies.explicit(DataTypes.STRING()),
                    InputTypeStrategies.explicit(DataTypes.STRING())),
                InputTypeStrategies.sequence(
                    InputTypeStrategies.explicit(DataTypes.STRING()),
                    InputTypeStrategies.explicit(DataTypes.STRING()),
                    InputTypeStrategies.explicit(DataTypes.STRING()))))
        .outputTypeStrategy(
            callContext -> {
              var argumentCount = callContext.getArgumentDataTypes().size();
              if (argumentCount > ARG_VARIABLES_TYPE) {
                checkVariablesType(callContext);
              }
              if (argumentCount > ARG_OUTPUT_TYPE) {
                checkOutputType(callContext);
              }
              return Optional.of(DataTypes.STRING());
            })
        .build();
  }

  /** Validates the output type during planning, so that a bad type never reaches a job. */
  private static void checkOutputType(CallContext callContext) {
    if (!callContext.isArgumentLiteral(ARG_OUTPUT_TYPE)
        || callContext.isArgumentNull(ARG_OUTPUT_TYPE)) {
      throw new ValidationException(
          "cel_check: the third argument must be a string literal with the output type of the"
              + " policy, for example 'STRING'.");
    }

    callContext
        .getArgumentValue(ARG_OUTPUT_TYPE, String.class)
        .ifPresent(outputType -> CelEvaluatePlan.parseOutputType(outputType, "cel_check"));
  }

  /** Validates the variables type during planning, so that a bad type never reaches a job. */
  private static void checkVariablesType(CallContext callContext) {
    if (!callContext.isArgumentLiteral(ARG_VARIABLES_TYPE)
        || callContext.isArgumentNull(ARG_VARIABLES_TYPE)) {
      throw new ValidationException(
          "cel_check: the second argument must be a string literal with the ROW type of the"
              + " policy variables, for example 'ROW<temp INT, status STRING>'.");
    }

    callContext
        .getArgumentValue(ARG_VARIABLES_TYPE, String.class)
        .ifPresent(cel_check::variablesRowType);
  }

  /**
   * Parses the variables type.
   *
   * @throws ValidationException if the type is not a valid Flink ROW type
   */
  static RowType variablesRowType(String variablesType) {
    LogicalType parsedType = CelTypeMapping.parseFlinkType(variablesType, "cel_check");
    if (!(parsedType instanceof RowType variablesRowType)) {
      throw new ValidationException(
          "cel_check: '%s' must be a ROW type that lists the policy variables, for example 'ROW<temp INT, status STRING>'."
              .formatted(variablesType));
    }
    return variablesRowType;
  }
}
