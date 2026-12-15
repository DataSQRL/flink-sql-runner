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

import com.datasqrl.flinkrunner.stdlib.cel.CelEvaluatePlan.PolicyVariable;
import com.google.protobuf.NullValue;
import dev.cel.common.CelOptions;
import dev.cel.common.CelValidationException;
import dev.cel.common.ast.CelExpr.ExprKind;
import dev.cel.common.types.CelType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerBuilder;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import dev.cel.runtime.CelEvaluationException;
import dev.cel.runtime.CelRuntime;
import dev.cel.runtime.CelRuntimeFactory;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.Row;

/**
 * Compiles CEL policies against the typed policy variables of a {@link CelEvaluatePlan} and
 * evaluates them against input rows.
 *
 * <p>The variables and their types come from the plan, so a policy that reads an unknown column or
 * compares values of different types fails when it compiles, not on each row. So does a policy
 * whose result type does not match the output type, for example a string for a BOOLEAN output. Each
 * policy text compiles once: the result, a program or a compile error, is cached by the policy
 * text. The cache keeps the {@value #COMPILED_POLICY_CACHE_SIZE} most recently used policies.
 *
 * <p>The CEL standard library has no clock function, so a policy reads time only from its input
 * columns, and a replay gives the same result.
 *
 * <p>An evaluator is not thread-safe. Each parallel instance of {@link cel_evaluate} has its own.
 */
final class PolicyEvaluator {

  static final int COMPILED_POLICY_CACHE_SIZE = 1000;

  /**
   * The most iterations that the macros of one evaluation ({@code all}, {@code exists}, {@code
   * map}, {@code filter}) can run. Nested macros multiply their iterations, so a valid policy can
   * need more steps than a job can ever run. Above the limit, the evaluation fails with an error
   * row.
   */
  static final int MAX_COMPREHENSION_ITERATIONS = 100_000;

  /**
   * Lets an int column and a double literal, or the reverse, compare with each other. Without it,
   * {@code amount >= 100} fails for a DOUBLE column, because {@code 100} is a CEL int. Also limits
   * the macro iterations to {@link #MAX_COMPREHENSION_ITERATIONS}, and lets the runtime read a ROW
   * value as a struct, see {@link RowValue}.
   */
  private static final CelOptions CEL_OPTIONS =
      CelOptions.current()
          .enableHeterogeneousNumericComparisons(true)
          .enableCelValue(true)
          .comprehensionMaxIterations(MAX_COMPREHENSION_ITERATIONS)
          .build();

  /** Finds the names in a CEL compile error such as "undeclared reference to 'opens_at'". */
  private static final Pattern UNDECLARED_REFERENCE =
      Pattern.compile("undeclared reference to '([^']+)'");

  private final List<PolicyVariable> policyVariables;
  private final Map<String, String> unsupportedColumnTypes;
  private final DataType outputDataType;
  private final CelCompiler compiler;
  private final CelRuntime runtime;
  private final Map<String, CompiledPolicy> compiledPolicies;

  /**
   * The result of evaluating a policy against one row.
   *
   * @param output the policy result, as the external Flink value of the output type
   */
  record PolicyResult(Object output, String error) {

    /** The result of a row without a policy: nothing was evaluated, so nothing failed. */
    static final PolicyResult NO_POLICY = new PolicyResult(null, null);

    static PolicyResult of(Object output) {
      return new PolicyResult(output, null);
    }

    static PolicyResult failed(String error) {
      return new PolicyResult(null, error);
    }
  }

  /** A compiled policy: either a program to run, or the error that stopped the compilation. */
  record CompiledPolicy(CelRuntime.Program program, String compileError) {}

  /**
   * @param unsupportedColumnTypes the input columns without a CEL type, mapped to their Flink type
   * @param outputType the Flink type of the policy result. {@link CelTypeMapping#outputCelType}
   *     must support it.
   */
  PolicyEvaluator(
      List<PolicyVariable> policyVariables,
      Map<String, String> unsupportedColumnTypes,
      LogicalType outputType) {
    this.policyVariables = policyVariables;
    this.unsupportedColumnTypes = unsupportedColumnTypes;
    this.outputDataType = TypeConversions.fromLogicalToDataType(outputType);

    var compilerBuilder =
        policyCompilerBuilder()
            .setResultType(CelTypeMapping.outputCelType(outputType).orElseThrow());
    var variableCelTypes = new ArrayList<CelType>(policyVariables.size());
    for (var policyVariable : policyVariables) {
      var variableCelType = CelTypeMapping.celType(policyVariable.columnType()).orElseThrow();
      compilerBuilder.addVar(policyVariable.name(), variableCelType);
      variableCelTypes.add(variableCelType);
    }
    this.compiler =
        compilerBuilder
            .setTypeProvider(CelTypeMapping.structTypeProvider(variableCelTypes))
            .build();
    this.runtime = CelRuntimeFactory.standardCelRuntimeBuilder().setOptions(CEL_OPTIONS).build();
    this.compiledPolicies =
        new LinkedHashMap<>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, CompiledPolicy> eldest) {
            return size() > COMPILED_POLICY_CACHE_SIZE;
          }
        };
  }

  /** The compiler settings that every policy uses: the options and the macros. */
  private static CelCompilerBuilder policyCompilerBuilder() {
    return CelCompilerFactory.standardCelCompilerBuilder()
        .setOptions(CEL_OPTIONS)
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS);
  }

  /** Only its parser is used, so it declares no variables. */
  private static final CelCompiler GRAMMAR_PARSER = policyCompilerBuilder().build();

  /**
   * Checks only the grammar of a policy: returns the parse error, or null when the policy is valid
   * CEL. It does not check names, types or the result type.
   */
  static String grammarError(String policy) {
    try {
      GRAMMAR_PARSER.parse(policy).getAst();
      return null;
    } catch (CelValidationException parseError) {
      return parseError.getMessage();
    }
  }

  /**
   * Checks whether a policy can read a variable with this name. The CEL parser reads the name
   * alone, and the name passes only if the result is an identifier with the same name. The parser
   * applies the CEL rules, so {@code my-col} (a subtraction), {@code in} (a reserved word) and
   * {@code true} (a constant) do not pass.
   */
  static boolean isCelIdentifier(String name) {
    try {
      var parsedName = GRAMMAR_PARSER.parse(name).getAst().getExpr();
      return parsedName.getKind() == ExprKind.Kind.IDENT && parsedName.ident().name().equals(name);
    } catch (CelValidationException parseError) {
      return false;
    }
  }

  /** Evaluates a policy against the policy variables of an input row. */
  PolicyResult evaluate(String policy, Row input) {
    if (policy == null) {
      return PolicyResult.NO_POLICY;
    }

    var compiledPolicy = compiledPolicy(policy);
    if (compiledPolicy.compileError() != null) {
      return PolicyResult.failed(compiledPolicy.compileError());
    }

    Object policyResult;
    try {
      policyResult = compiledPolicy.program().eval(celVariables(input));
    } catch (CelEvaluationException evaluationError) {
      return PolicyResult.failed(evaluationError.getMessage());
    } catch (RuntimeException unexpectedError) {
      return PolicyResult.failed(internalError(unexpectedError));
    }

    // The output column is nullable, but a NULL output with no error means "no policy". The
    // compiler rejects a null literal, but a nullable column can still give null at runtime.
    if (policyResult instanceof NullValue) {
      return PolicyResult.failed(
          "The policy returned null, but the output type is %s."
              .formatted(outputDataType.getLogicalType().asSummaryString()));
    }

    try {
      return PolicyResult.of(CelTypeMapping.flinkValue(policyResult, outputDataType));
    } catch (IllegalArgumentException outputTypeMismatch) {
      return PolicyResult.failed(outputTypeMismatch.getMessage());
    } catch (RuntimeException unexpectedError) {
      return PolicyResult.failed(internalError(unexpectedError));
    }
  }

  /**
   * The error message for an exception that this class does not expect, for example from a bug in
   * the value conversion. It goes into {@code cel_error} like any other error, so one row cannot
   * fail the job.
   */
  private static String internalError(RuntimeException unexpectedError) {
    return "Internal error: " + unexpectedError;
  }

  /** Returns the cached compilation of a policy, and compiles it on first use. */
  CompiledPolicy compiledPolicy(String policy) {
    return compiledPolicies.computeIfAbsent(policy, this::compile);
  }

  private CompiledPolicy compile(String policy) {
    try {
      var abstractSyntaxTree = compiler.compile(policy).getAst();
      return new CompiledPolicy(runtime.createProgram(abstractSyntaxTree), null);
    } catch (CelValidationException compileError) {
      return new CompiledPolicy(null, explainUnsupportedColumn(compileError.getMessage()));
    } catch (CelEvaluationException programError) {
      return new CompiledPolicy(null, programError.getMessage());
    } catch (RuntimeException unexpectedError) {
      return new CompiledPolicy(null, internalError(unexpectedError));
    }
  }

  /**
   * CEL reports a column without a CEL type as an unknown name. This puts the real reason, the
   * column's Flink type, in front of the CEL error.
   */
  private String explainUnsupportedColumn(String celCompileError) {
    var undeclaredReference = UNDECLARED_REFERENCE.matcher(celCompileError);
    while (undeclaredReference.find()) {
      var columnName = undeclaredReference.group(1);
      var columnType = unsupportedColumnTypes.get(columnName);
      if (columnType != null) {
        return "Column '%s' has the type %s, which a CEL policy cannot read. Convert it in SQL before cel_evaluate, for example to a STRING.\n%s"
            .formatted(columnName, columnType, celCompileError);
      }
    }
    return celCompileError;
  }

  private Map<String, Object> celVariables(Row input) {
    var celVariables = new HashMap<String, Object>(policyVariables.size() * 2);
    for (var policyVariable : policyVariables) {
      celVariables.put(
          policyVariable.name(),
          CelTypeMapping.celValue(
              input.getField(policyVariable.columnIndex()), policyVariable.columnType()));
    }
    return celVariables;
  }
}
