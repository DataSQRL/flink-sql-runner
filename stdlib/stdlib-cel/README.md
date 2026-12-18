# CEL Evaluate

`cel_evaluate` is a Process Table Function (PTF). It evaluates the [CEL](https://cel.dev) policy of each row against the same row, and appends the result.

Use it for rules that users add or change at runtime, such as access grants, approval rules or alert conditions. Store each policy as a CEL string in a versioned table, join it to the events with an event-time temporal join, and evaluate it with `cel_evaluate`:

```sql
IMPORT stdlib.cel.*;

_ReadingPolicyCur := DISTINCT ReadingPolicy ON rule_set ORDER BY updated_at DESC;

ReadingsWithPolicy := SELECT r.device, r.temp, r.status, r.event_time, p.policy
  FROM Readings r
  JOIN _ReadingPolicyCur FOR SYSTEM_TIME AS OF r.event_time AS p
    ON p.rule_set = r.rule_set;

ReadingResult := SELECT device, event_time, cel_output, cel_error
  FROM cel_evaluate(
    input   => TABLE ReadingsWithPolicy,
    policy  => DESCRIPTOR(policy),       -- exactly one STRING column
    on_time => DESCRIPTOR(event_time));  -- required if the input has an event-time attribute, only for an insert-only input
```

With the policy `temp > 75 && status == "ACTIVE"`, a reading with `temp = 78` and `status = 'ACTIVE'` gives `cel_output = true`.

## Output type

By default, a policy returns a boolean. The optional `output_type` argument lets a policy return another type. It is a string literal with a Flink type:

```sql
SELECT device, cel_output AS message, cel_error
  FROM cel_evaluate(
    input       => TABLE ReadingsWithPolicy,
    policy      => DESCRIPTOR(policy),
    output_type => 'STRING');
```

| `output_type` | Policy | Reading | `cel_output` | `cel_error` |
|---|---|---|---|---|
| `BOOLEAN` (default) | `temp > 80 && status == "ACTIVE"` | `temp = 90`, `status = 'ACTIVE'` | `true` | NULL |
| `STRING` | `temp > 80 ? "too hot" : "ok"` | `temp = 90` | `too hot` | NULL |
| `MAP<STRING, STRING>` | `temp > 80 ? {"msg": "too hot", "severity": "high"} : {}` | `temp = 90` | `{msg=too hot, severity=high}` | NULL |
| `ARRAY<STRING>` | `tags.filter(tag, tag.startsWith("eu"))` | `tags = ['eu-west', 'lab']` | `[eu-west]` | NULL |
| `STRING` | `temp > 80` | any | NULL | `... expected type 'string' but found 'bool' ...` |

- The `cel_output` column has the output type, and it is always nullable.
- The output type can be any type in the table above, except `ROW` and `DATE`, also inside an `ARRAY` or `MAP`. A policy cannot build a `ROW` struct, so use a `MAP` for a result with several fields.
- A type with a length limit, such as `VARCHAR(5)`, `CHAR(3)` or `BINARY(2)`, fails during planning, because a CEL string has no length limit. Use `STRING` or `BYTES`, and cast the column in SQL after `cel_evaluate`.
- A policy whose result has another type fails to compile, so `cel_check` rejects it.
- The compiler cannot check every result, for example the result of a `dyn` column or a list with mixed types such as `[temp, "x"]`. Such a result fails when it is evaluated, with an error such as `The policy returned a string, but the output type is INT.`
- An integer result that does not fit an `INT`, `SMALLINT` or `TINYINT` output fails when it is evaluated, and so does a double that does not fit a `FLOAT`. A timestamp or interval result is cut to the precision of the type, as a Flink `CAST` does: `TIMESTAMP(3)` keeps milliseconds. A `DECIMAL` output rounds the CEL double to the scale, and fails if the value does not fit the precision.
- A policy cannot return `null`. The compiler rejects a `null` result, and also `temp > 80 ? "too hot" : null`. A null that comes from a column at runtime, such as `tags[0]` for `tags = [NULL]`, gives the error `The policy returned null, but the output type is STRING.` Return an empty value, such as `""` or `{}`, for "no result". A null inside an `ARRAY` or `MAP` result is valid.

## Policy variables

Every input column except the policy column is a CEL variable with the same name. Its CEL type comes from its Flink type during planning.

A policy can read a column only if the column name is a CEL identifier: a letter or `_`, then letters, digits or `_`, and not a reserved word such as `in`, `null` or `if`. Rename other columns in SQL before `cel_evaluate`, for example `` `my-col` AS my_col ``. The planner logs a warning for them.

| Flink type | CEL type |
|---|---|
| `CHAR`, `VARCHAR` | `string` |
| `BOOLEAN` | `bool` |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT` | `int` |
| `FLOAT`, `DOUBLE`, `DECIMAL` | `double` |
| `BINARY`, `VARBINARY` | `bytes` |
| `TIMESTAMP`, `TIMESTAMP_LTZ` | `timestamp` (a `TIMESTAMP` is read as UTC) |
| `DATE` | `timestamp` at midnight UTC: `2025-05-01` is `2025-05-01T00:00:00Z` |
| `INTERVAL DAY TO SECOND` | `duration`: `INTERVAL '2' HOUR` is `duration("2h")` |
| `ARRAY<T>` | `list(T)` |
| `MAP<K, V>` with a string, integer or boolean key | `map(K, V)` |
| `ROW` | a struct with one typed field for each Flink field: a policy reads `address.city` |

- A `DECIMAL` becomes a `double`, which keeps about 15 significant digits. Compare large or exact amounts in SQL, or cast them to `STRING`.
- A nullable scalar column is a CEL wrapper type, so a policy can test it: `temp != null && temp > 80`. Without the test, a NULL value gives an evaluation error.
- A nullable `ARRAY` or `MAP` column is `dyn`. A policy can test it with `== null`, but the compiler does not check its element types.
- A `ROW` keeps its field types, also when it is nullable or inside an `ARRAY`. So a wrong field name, such as `address.ctiy`, fails when the policy compiles, and `cel_check` rejects it. A nullable `ROW` can be tested with `== null`. A field of a `ROW` behaves as a field of a CEL struct: for a NULL field, `has(address.city)` is false and `address.city == null` is true. So both `has(address.city) && address.city.startsWith("B")` and `address.city != null && address.city.startsWith("B")` give false, not an error. `has()` on a `ROW` field is true when the field is not NULL. Unlike proto3, `0`, `""` and an empty array count as set, because they are real values in SQL. A field of a NULL nested `ROW` cannot be read, so guard it first: `has(item.detail) && has(item.detail.a)`. A `ROW` with a field name that is not a CEL identifier becomes `map(string, dyn)`, and a policy reads its fields by key: `address["my-field"]`.
- `TIMESTAMP` and `DATE` have no time zone, so they are read as UTC. A date column compares at midnight UTC, not at midnight in local time: `installed_on < timestamp("2025-06-01T00:00:00Z")`. To compare in another time zone, convert the column in SQL first.
- Columns of other types, such as `TIME` and `INTERVAL YEAR TO MONTH`, are not variables, because CEL has no type for them. A policy that reads one fails with an error that names the column type, for example: `Column 'opens_at' has the type TIME(0), which a CEL policy cannot read. Convert it in SQL before cel_evaluate, for example to a STRING.`
- An int and a double compare with each other: `amount >= 100` works for a `DOUBLE` column. In arithmetic, write a double literal with a double column: `amount + 1.0`.
- The CEL standard library and its macros (`has`, `all`, `exists`, `exists_one` or `existsOne`, `map`, `filter`) are available. CEL extensions are not enabled.
- A policy has no clock function. It reads time only from its input columns, so a replay gives the same result.

## Output

The output contains all input columns, followed by these appended columns, followed by the framework's `rowtime` column when `on_time` is given:

| Column | Type | Value |
|---|---|---|
| `cel_output` | the `output_type`, `BOOLEAN` by default | The result of the policy. NULL when the policy fails or is NULL. |
| `cel_error` | `STRING` | Why the policy failed to compile or to evaluate. NULL otherwise. |

| Case | `cel_output` | `cel_error` |
|---|---|---|
| The policy returns a value | the value | NULL |
| The policy does not compile, for example an unknown column or a type error | NULL | the compile error |
| The evaluation fails, for example a comparison with a NULL value | NULL | the evaluation error |
| The policy is NULL, for example no policy version matches a `LEFT JOIN` | NULL | NULL |

A failed policy never fails the job. Filter or alert on `cel_error IS NOT NULL` to find bad policies.

## Input that changes

The input can also be a table that changes, such as an aggregate or a CDC table. Each output row then has the change kind of its input row, so the output holds the policy result of the current rows. An insert-only input gives an insert-only output.

For example, a CDC table holds the stock of each product, and the policy `stock < reorder_level` marks the products to reorder. The stock of P1 falls from 40 to 5, and P2 is deleted:

| Input change | Output change |
|---|---|
| `+I (P1, 40, 10)` | `+I (P1, 40, 10, cel_output = false)` |
| `+I (P2, 30, 10)` | `+I (P2, 30, 10, cel_output = false)` |
| `-U (P1, 40, 10)` | `-U (P1, 40, 10, cel_output = false)` |
| `+U (P1, 5, 10)` | `+U (P1, 5, 10, cel_output = true)` |
| `-D (P2, 30, 10)` | `-D (P2, 30, 10, cel_output = false)` |

The final result holds one row: P1 with `cel_output = true`.

- The output shows each update as a remove row and an add row. For an upsert input, Flink adds a step before the function to make the remove rows. That step keeps the last row of each key in state. The function itself keeps no state.
- Each output row that removes a row matches the earlier output row exactly. A delete that carries only the key enters the function with all its columns.
- `on_time` is only available for an insert-only input. If an input that changes has an event-time attribute, cast the column to a regular timestamp before `cel_evaluate`, for example `CAST(event_time AS TIMESTAMP_LTZ(3))`.

## Planning errors

The call fails during planning when:

- `policy` names no column, more than one column, a missing column, or a column that is not a string.
- `output_type` is not a string literal, not a valid Flink type, or a type that a policy cannot return.
- The input already has a column named `cel_output` or `cel_error`.
- The input has a processing-time attribute, for example `PROCTIME()`. Cast the column before `cel_evaluate`, for example `CAST(processed_at AS TIMESTAMP_LTZ(3))`.
- The input has an event-time attribute and `on_time` does not name it.
- `on_time` is given and the input is not insert-only.

## Check a policy before it is in force: `cel_check`

`cel_evaluate` finds a bad policy only when a row uses it. `cel_check(policy, variables_type [, output_type])` finds it when the policy is submitted. It is a scalar function: it compiles the policy and returns the compile error, or NULL when the policy is valid. It does not evaluate the policy.

The second argument is a string literal with a Flink `ROW` type. Each field is a policy variable, with the same type mapping as above. Use the columns that `cel_evaluate` gets, with the same types and the same `NOT NULL` markers, without the policy column:

```sql
_PolicyChecked := SELECT *,
    cel_check(policy, 'ROW<device STRING NOT NULL, temp INT, status STRING>') AS policy_error
  FROM PolicySubmission;

_PolicyAccepted := SELECT * FROM _PolicyChecked WHERE policy_error IS NULL;

_ReadingPolicyCur := DISTINCT _PolicyAccepted ON rule_set ORDER BY updated_at DESC;
```

| Policy | `cel_check` returns |
|---|---|
| `temp > 75 && status == "ACTIVE"` | NULL |
| `tmp > 75` | `... undeclared reference to 'tmp' ...` |
| `temp >` | `... mismatched input '<EOF>' ...` |
| `temp > "high"` | `... found no matching overload for '_>_' ...` |
| NULL | NULL, so a NULL policy passes, as in a SQL `CHECK` constraint |

- Keep `variables_type` equal to the columns of the `cel_evaluate` input, without the policy column. If a column is missing from `variables_type`, `cel_check` rejects a policy that `cel_evaluate` accepts.
- Copy each `NOT NULL` marker too. To see the exact types, run `DESCRIBE` on the `cel_evaluate` input table. The reason: CEL has no "nullable" flag like Flink has. So a nullable column and a `NOT NULL` column get different CEL types, and a policy can compile against one and fail against the other:

  | Flink type | CEL type | `temp == null` |
  |---|---|---|
  | `INT` | `wrapper(int)` | compiles |
  | `INT NOT NULL` | `int` | fails: `found no matching overload for '_==_' applied to '(int, null)'` |

  Example: the input has `temp INT NOT NULL`, but `variables_type` is `'ROW<temp INT>'`. Then `cel_check` accepts `temp == null`, and `cel_evaluate` rejects it on every row. The same applies to an `ARRAY` or `MAP` column. A nullable one is `dyn`, so `cel_check` does not check its elements.
- A rejected policy never reaches the versioned table, so the policy in force stays the last valid one.
- Return `policy_error` to the submitter, for example in the API result or an audit table.
- For a policy with an `output_type`, give the same type as the third argument: `cel_check(policy, 'ROW<temp INT>', 'STRING')`. The default is `'BOOLEAN'`.
- A missing, non-literal or invalid `variables_type` or output type fails during planning.
- `cel_check` runs in Flink. A `CHECK` constraint that rejects the API call itself needs `CHECK` support in SQRL (DataSQRL/sqrl#2676) and a server that can run the function.

### Grammar-only check: `cel_check(policy)`

With one argument, `cel_check` checks only that the policy is valid CEL. Use it only where the columns are not known when a policy is submitted.

| Policy | `cel_check(policy)` | `cel_check(policy, 'ROW<temp INT, status STRING>')` |
|---|---|---|
| `temp > 75` | NULL | NULL |
| `hello world` | `... extraneous input 'world' ...` | the same error |
| `tmp > 75` | NULL | `... undeclared reference to 'tmp' ...` |
| `temp + 1` | NULL | `... expected type 'bool' but found ...` |

**Warning:** the grammar-only form accepts a policy with an unknown column, a type mismatch or a result that is not a boolean. Such a policy goes into force and then fails on every row in `cel_evaluate`. Use the strict form whenever the columns are known.

## Planning warning

When the input has columns that no policy can read, the planner logs one warning for them, for example when SQRL compiles the script:

```text
cel_evaluate: policies cannot read these columns, because CEL has no type for them: opens_at (TIME(0)). Convert them in SQL before cel_evaluate to make them readable.
cel_evaluate: policies cannot read these columns, because their names are not CEL identifiers: max-temp. Rename them in SQL before cel_evaluate, for example `my-col` AS my_col.
```

The job still starts. Only a policy that reads such a column fails, at runtime, with the error in the `cel_error` column.

## Runtime

- Each policy text compiles once per parallel instance. The compiled program, or the compile error, is cached for the 1000 most recently used policies.
- One evaluation runs at most 100,000 macro iterations (`all`, `exists`, `map`, `filter`). Nested macros multiply their iterations. A policy that needs more fails with `Iteration budget exceeded` in `cel_error`, so it cannot block the job.
- The input has row semantics, so the function does not shuffle rows by key. It keeps no state and registers no timers.
- The function copies the input columns into each output row. An event-time attribute column becomes a regular timestamp in the output, and the framework's `rowtime` column carries the event time.
- CEL and its dependencies (Guava, Protobuf, ANTLR, RE2/J) are shaded and relocated into this module's JAR, so they cannot conflict with other versions on the classpath.
