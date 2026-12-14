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

import static org.apache.flink.table.api.DataTypes.BOOLEAN;
import static org.apache.flink.table.api.DataTypes.FIELD;
import static org.apache.flink.table.api.DataTypes.ROW;
import static org.apache.flink.table.api.DataTypes.STRING;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.functions.TableSemantics;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.CallContext;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeFamily;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.utils.LogicalTypeChecks;
import org.apache.flink.types.ColumnList;
import org.apache.flink.types.RowKind;

/**
 * The validated, planning-time description of a {@link cel_evaluate} call.
 *
 * <p>A plan is derived from the call's {@link CallContext} during type inference, where it performs
 * all planning-time validation, and again when the function is specialized for runtime, where it
 * tells the function which column holds the policy and which columns are policy variables.
 */
@Getter
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class CelEvaluatePlan implements Serializable {

  private static final long serialVersionUID = 1L;

  static final int ARG_INPUT = 0;
  static final int ARG_POLICY = 1;

  /** Number of arguments declared by the function, excluding the framework's system arguments. */
  static final int DECLARED_ARG_COUNT = 2;

  /** Offset of the framework's {@code on_time} argument from the end of the argument list. */
  private static final int SYSTEM_ARG_ON_TIME_OFFSET = 2;

  /** Passed as the policy column index when every column is a policy variable. */
  static final int NO_POLICY_COLUMN = -1;

  /** The form of a CEL identifier, the only form of name that a policy can read. */
  private static final Pattern CEL_IDENTIFIER = Pattern.compile("[_a-zA-Z][_a-zA-Z0-9]*");

  /** The literals and reserved words of CEL, which the CEL parser does not read as identifiers. */
  static final Set<String> CEL_RESERVED_WORDS =
      Set.of(
          "true",
          "false",
          "null",
          "in",
          "as",
          "break",
          "const",
          "continue",
          "else",
          "for",
          "function",
          "if",
          "import",
          "let",
          "loop",
          "package",
          "namespace",
          "return",
          "var",
          "void",
          "while");

  static final String MATCHED_COLUMN = "matched";
  static final String ERROR_COLUMN = "error";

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
   * One input column that a policy reads as a CEL variable of the same name.
   *
   * @param columnType the Flink type, which {@link CelTypeMapping} maps to the CEL type
   */
  public record PolicyVariable(String name, int columnIndex, LogicalType columnType)
      implements Serializable {}

  /** The columns this function appends to the pass-through input columns. */
  public DataType outputDataType() {
    return ROW(FIELD(MATCHED_COLUMN, BOOLEAN()), FIELD(ERROR_COLUMN, STRING()));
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

    checkInsertOnly(callContext);
    checkOutputNames(inputType);
    var policyColumnIndex = policyColumnIndex(callContext, inputType);
    checkOnTime(callContext, inputType);

    return new CelEvaluatePlan(
        policyColumnIndex,
        policyVariables(inputType, policyColumnIndex),
        unsupportedColumnTypes(inputType),
        nonIdentifierColumnNames(inputType, policyColumnIndex));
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
          && isCelIdentifier(columnName)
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
      if (columnIndex != policyColumnIndex && !isCelIdentifier(columnName)) {
        nonIdentifierColumnNames.add(columnName);
      }
    }
    return List.copyOf(nonIdentifierColumnNames);
  }

  /** A CEL identifier starts with a letter or {@code _} and is not a reserved word of CEL. */
  static boolean isCelIdentifier(String name) {
    return CEL_IDENTIFIER.matcher(name).matches() && !CEL_RESERVED_WORDS.contains(name);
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

  private static void checkInsertOnly(CallContext callContext) {
    var changelogMode =
        callContext.getTableSemantics(ARG_INPUT).flatMap(TableSemantics::changelogMode);
    if (changelogMode.isPresent() && !changelogMode.get().containsOnly(RowKind.INSERT)) {
      throw new ValidationException(
          "`input => TABLE ...`: the input table must be insert-only, but it produces "
              + changelogMode.get()
              + ".");
    }
  }

  private static void checkOutputNames(RowType inputType) {
    var collisions =
        List.of(MATCHED_COLUMN, ERROR_COLUMN).stream()
            .filter(inputType.getFieldNames()::contains)
            .toList();
    if (!collisions.isEmpty()) {
      throw new ValidationException(
          "`input => TABLE ...`: the input already contains the column(s) %s that cel_evaluate appends. Please rename or project them away."
              .formatted(collisions));
    }
  }

  /**
   * Ensures event time is not silently dropped. The framework's {@code on_time} argument is only
   * visible during planning, when the call still carries the system arguments.
   */
  private static void checkOnTime(CallContext callContext, RowType inputType) {
    var argumentCount = callContext.getArgumentDataTypes().size();
    if (argumentCount <= DECLARED_ARG_COUNT) {
      return;
    }

    var rowtimeColumns =
        inputType.getFields().stream()
            .filter(field -> LogicalTypeChecks.isRowtimeAttribute(field.getType()))
            .map(RowType.RowField::getName)
            .toList();
    if (rowtimeColumns.isEmpty()) {
      return;
    }

    var onTimeColumns =
        callContext
            .getArgumentValue(argumentCount - SYSTEM_ARG_ON_TIME_OFFSET, ColumnList.class)
            .map(ColumnList::getNames)
            .orElse(List.of());
    if (onTimeColumns.stream().noneMatch(rowtimeColumns::contains)) {
      throw new ValidationException(
          "`on_time`: the input has the event-time attribute '%s', so `on_time => DESCRIPTOR(%s)` must be supplied. Otherwise event time would be dropped."
              .formatted(rowtimeColumns.get(0), rowtimeColumns.get(0)));
    }
  }
}
