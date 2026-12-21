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

import static org.apache.flink.table.api.DataTypes.FIELD;
import static org.apache.flink.table.api.DataTypes.ROW;
import static org.apache.flink.table.api.DataTypes.STRING;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.flink.table.types.logical.utils.LogicalTypeUtils;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.ColumnList;

/**
 * The validated, planning-time description of a {@link cel_evaluate} call.
 *
 * <p>A plan is derived from the call's {@link CallContext} during type inference, where it performs
 * all planning-time validation, and again when the function is specialized for runtime, where it
 * tells the function which column holds the policy, which columns are policy variables and which
 * type the policy returns.
 */
@Getter
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class CelEvaluatePlan implements Serializable {

  private static final long serialVersionUID = 1L;

  static final int ARG_INPUT = 0;
  static final int ARG_POLICY = 1;
  static final int ARG_OUTPUT_TYPE = 2;

  /** Number of arguments declared by the function, excluding the framework's system arguments. */
  static final int DECLARED_ARG_COUNT = 3;

  /** The output type when the call has no {@code output_type} argument. */
  static final String DEFAULT_OUTPUT_TYPE = "BOOLEAN";

  /** Offset of the framework's {@code on_time} argument from the end of the argument list. */
  private static final int SYSTEM_ARG_ON_TIME_OFFSET = 2;

  /** Passed as the policy column index when every column is a policy variable. */
  static final int NO_POLICY_COLUMN = -1;

  static final String OUTPUT_COLUMN = "cel_output";
  static final String ERROR_COLUMN = "cel_error";

  /**
   * The input columns, which the function copies into each output row. A time attribute column is a
   * regular timestamp here, because only the framework's {@code rowtime} column is a time attribute
   * in the output.
   */
  private final RowType inputColumns;

  /** The index of the input column that holds the CEL policy of each row. */
  private final int policyColumnIndex;

  /** The input columns that a policy can read, in input order. */
  private final List<PolicyVariable> policyVariables;

  /**
   * The input columns that a policy cannot read, because CEL has no type for them, mapped to their
   * Flink type. A policy that reads one gets an error that names the type.
   */
  private final Map<String, String> unsupportedColumnTypes;

  /**
   * The input columns that a policy cannot read, because their names are not CEL identifiers, in
   * input order. The policy column is not one of them.
   */
  private final List<String> nonIdentifierColumnNames;

  /**
   * The Flink type of the {@code cel_output} column, from the {@code output_type} argument. It is
   * always nullable, because the column is NULL when the policy fails or the row has no policy.
   */
  private final LogicalType outputType;

  /**
   * One input column that a policy reads as a CEL variable of the same name.
   *
   * @param columnType the Flink type, which {@link CelTypeMapping} maps to the CEL type
   */
  public record PolicyVariable(String name, int columnIndex, LogicalType columnType)
      implements Serializable {}

  /** The input columns, followed by {@code cel_output} and {@code cel_error}. */
  public DataType outputDataType() {
    var inputFields =
        inputColumns.getFields().stream()
            .map(
                column ->
                    FIELD(
                        column.getName(), TypeConversions.fromLogicalToDataType(column.getType())));
    var appendedFields =
        Stream.of(
            FIELD(OUTPUT_COLUMN, TypeConversions.fromLogicalToDataType(outputType)),
            FIELD(ERROR_COLUMN, STRING()));
    return ROW(Stream.concat(inputFields, appendedFields).toList());
  }

  /**
   * Derives and validates a plan from a call context.
   *
   * @throws ValidationException if the call violates the function's typing contract
   */
  public static CelEvaluatePlan fromCallContext(CallContext callContext) {
    var inputLogicalType = callContext.getArgumentDataTypes().get(ARG_INPUT).getLogicalType();
    if (!(inputLogicalType instanceof RowType inputType)) {
      throw new ValidationException("cel_evaluate: 'input' must be a table argument.");
    }

    checkOutputNames(inputType);
    checkNoProcessingTime(inputType);
    var policyColumnIndex = policyColumnIndex(callContext, inputType);
    checkOnTime(callContext, inputType);

    return new CelEvaluatePlan(
        (RowType) LogicalTypeUtils.removeTimeAttributes(inputType),
        policyColumnIndex,
        policyVariables(inputType, policyColumnIndex),
        unsupportedColumnTypes(inputType),
        nonIdentifierColumnNames(inputType, policyColumnIndex),
        outputType(callContext));
  }

  /**
   * Parses and checks an output type, for example {@code STRING} or {@code MAP<STRING, STRING>}.
   *
   * @param errorPrefix the start of the error message, which names the function or the argument
   * @throws ValidationException if the text is not a Flink type that a policy can return
   */
  static LogicalType parseOutputType(String outputTypeText, String errorPrefix) {
    var outputType = CelTypeMapping.parseFlinkType(outputTypeText, errorPrefix);
    var lengthLimitedType = CelTypeMapping.findLengthLimitedType(outputType);
    if (lengthLimitedType.isPresent()) {
      throw new ValidationException(
          "%s: a policy cannot return the type %s, because %s has a length limit. Use STRING or BYTES, and cast the column in SQL after cel_evaluate."
              .formatted(
                  errorPrefix,
                  outputType.asSummaryString(),
                  lengthLimitedType.get().asSummaryString()));
    }
    if (CelTypeMapping.outputCelType(outputType).isEmpty()) {
      throw new ValidationException(
          "%s: a policy cannot return the type %s. Use a type that CEL can hold, other than ROW and DATE, for example STRING or MAP<STRING, STRING>."
              .formatted(errorPrefix, outputType.asSummaryString()));
    }
    return outputType.copy(true);
  }

  /**
   * Every input column except the policy column is a policy variable, if CEL has a type for it and
   * its name is a CEL identifier. A policy that reads another column fails to compile.
   *
   * @param policyColumnIndex the column to leave out, or {@link #NO_POLICY_COLUMN}
   */
  static List<PolicyVariable> policyVariables(RowType inputType, int policyColumnIndex) {
    var policyVariables = new ArrayList<PolicyVariable>();
    for (var columnIndex = 0; columnIndex < inputType.getFieldCount(); columnIndex++) {
      var columnType = inputType.getTypeAt(columnIndex);
      var columnName = inputType.getFieldNames().get(columnIndex);
      if (columnIndex != policyColumnIndex
          && PolicyEvaluator.isCelIdentifier(columnName)
          && CelTypeMapping.celType(columnType).isPresent()) {
        policyVariables.add(new PolicyVariable(columnName, columnIndex, columnType));
      }
    }
    return List.copyOf(policyVariables);
  }

  /** The columns without a CEL type, mapped to their Flink type, in input order. */
  static Map<String, String> unsupportedColumnTypes(RowType inputType) {
    var unsupportedColumnTypes = new LinkedHashMap<String, String>();
    for (var column : inputType.getFields()) {
      if (CelTypeMapping.celType(column.getType()).isEmpty()) {
        unsupportedColumnTypes.put(column.getName(), column.getType().asSummaryString());
      }
    }
    return Collections.unmodifiableMap(unsupportedColumnTypes);
  }

  /**
   * The names of the input columns, except the policy column, that are not CEL identifiers, in
   * input order. A column named {@code my-col}, {@code 1st} or {@code in} is one of them.
   *
   * @param policyColumnIndex the column to leave out, or {@link #NO_POLICY_COLUMN}
   */
  static List<String> nonIdentifierColumnNames(RowType inputType, int policyColumnIndex) {
    var nonIdentifierColumnNames = new ArrayList<String>();
    for (var columnIndex = 0; columnIndex < inputType.getFieldCount(); columnIndex++) {
      var columnName = inputType.getFieldNames().get(columnIndex);
      if (columnIndex != policyColumnIndex && !PolicyEvaluator.isCelIdentifier(columnName)) {
        nonIdentifierColumnNames.add(columnName);
      }
    }
    return List.copyOf(nonIdentifierColumnNames);
  }

  // ------------------------------------------------------------------------------------------
  // Validation helpers
  // ------------------------------------------------------------------------------------------

  private static int policyColumnIndex(CallContext callContext, RowType inputType) {
    var policyColumns =
        callContext
            .getArgumentValue(ARG_POLICY, ColumnList.class)
            .map(ColumnList::getNames)
            .orElse(List.of());
    var policyArgument = "`policy => DESCRIPTOR(%s)`".formatted(String.join(", ", policyColumns));
    if (policyColumns.size() != 1) {
      throw new ValidationException(
          "%s: exactly one policy column is required, but %d were given."
              .formatted(policyArgument, policyColumns.size()));
    }

    var policyColumn = policyColumns.get(0);
    var policyColumnIndex = inputType.getFieldIndex(policyColumn);
    if (policyColumnIndex < 0) {
      throw new ValidationException(
          "%s: column '%s' does not exist in the input table. Available columns: %s"
              .formatted(policyArgument, policyColumn, inputType.getFieldNames()));
    }

    var policyType = inputType.getTypeAt(policyColumnIndex);
    if (!policyType.is(LogicalTypeFamily.CHARACTER_STRING)) {
      throw new ValidationException(
          "%s: column '%s' must hold the CEL policy as a STRING, but its type is %s."
              .formatted(policyArgument, policyColumn, policyType.asSummaryString()));
    }

    return policyColumnIndex;
  }

  private static LogicalType outputType(CallContext callContext) {
    var argumentName = "`output_type`";
    if (callContext.isArgumentNull(ARG_OUTPUT_TYPE)) {
      return parseOutputType(DEFAULT_OUTPUT_TYPE, argumentName);
    }
    if (!callContext.isArgumentLiteral(ARG_OUTPUT_TYPE)) {
      throw new ValidationException(
          "%s: the output type must be a string literal, for example 'STRING'."
              .formatted(argumentName));
    }
    var outputTypeText =
        callContext.getArgumentValue(ARG_OUTPUT_TYPE, String.class).orElse(DEFAULT_OUTPUT_TYPE);
    return parseOutputType(outputTypeText, argumentName);
  }

  private static void checkOutputNames(RowType inputType) {
    var collisions =
        List.of(OUTPUT_COLUMN, ERROR_COLUMN).stream()
            .filter(inputType.getFieldNames()::contains)
            .toList();
    if (!collisions.isEmpty()) {
      throw new ValidationException(
          "`input => TABLE ...`: the input already contains the column(s) %s that cel_evaluate appends. Please rename or project them away."
              .formatted(collisions));
    }
  }

  /**
   * The framework gives the function no value for a processing-time attribute, so the function
   * cannot copy such a column into the output. Without this check, the job fails at its first row,
   * because the output column is NOT NULL.
   */
  private static void checkNoProcessingTime(RowType inputType) {
    var processingTimeColumn =
        inputType.getFields().stream()
            .filter(field -> LogicalTypeChecks.isProctimeAttribute(field.getType()))
            .findFirst();
    if (processingTimeColumn.isPresent()) {
      throw new ValidationException(
          "`input => TABLE ...`: the column '%1$s' is a processing-time attribute, which cel_evaluate cannot copy into the output. Cast it before cel_evaluate, for example CAST(%1$s AS %2$s)."
              .formatted(
                  processingTimeColumn.get().getName(),
                  regularTimestampType(processingTimeColumn.get()).asSummaryString()));
    }
  }

  /** The type of a time attribute column as a nullable regular timestamp, for a CAST. */
  private static LogicalType regularTimestampType(RowType.RowField timeAttributeColumn) {
    return LogicalTypeUtils.removeTimeAttributes(timeAttributeColumn.getType()).copy(true);
  }

  /**
   * Ensures event time is not silently dropped. The framework's {@code on_time} argument is only
   * visible during planning, when the call still carries the system arguments.
   *
   * <p>The framework allows {@code on_time} only for an insert-only input, and the changelog mode
   * of the input is not known yet during this check. So the error also names the way to evaluate an
   * input that changes: cast the column to a regular timestamp.
   */
  private static void checkOnTime(CallContext callContext, RowType inputType) {
    var argumentCount = callContext.getArgumentDataTypes().size();
    if (argumentCount <= DECLARED_ARG_COUNT) {
      return;
    }

    var rowtimeColumns =
        inputType.getFields().stream()
            .filter(field -> LogicalTypeChecks.isRowtimeAttribute(field.getType()))
            .toList();
    if (rowtimeColumns.isEmpty()) {
      return;
    }

    var onTimeColumns =
        callContext
            .getArgumentValue(argumentCount - SYSTEM_ARG_ON_TIME_OFFSET, ColumnList.class)
            .map(ColumnList::getNames)
            .orElse(List.of());
    if (rowtimeColumns.stream().map(RowType.RowField::getName).noneMatch(onTimeColumns::contains)) {
      var rowtimeColumn = rowtimeColumns.get(0);
      throw new ValidationException(
          "`on_time`: the input has the event-time attribute '%1$s', so `on_time => DESCRIPTOR(%1$s)` must be supplied. Otherwise event time would be dropped. If the input is not insert-only, `on_time` is not available: cast the column instead, for example CAST(%1$s AS %2$s)."
              .formatted(
                  rowtimeColumn.getName(), regularTimestampType(rowtimeColumn).asSummaryString()));
    }
  }
}
