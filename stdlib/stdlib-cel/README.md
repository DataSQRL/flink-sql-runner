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

ReadingResult := SELECT device, event_time, matched, error
  FROM cel_evaluate(
    input   => TABLE ReadingsWithPolicy,
    policy  => DESCRIPTOR(policy),       -- exactly one STRING column
    on_time => DESCRIPTOR(event_time));  -- required if the input has an event-time attribute
```

With the policy `temp > 75 && status == "ACTIVE"`, a reading with `temp = 78` and `status = 'ACTIVE'` gives `matched = true`.

## Policy variables

Every input column except the policy column is a CEL variable with the same name. Its CEL type comes from its Flink type during planning:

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
| `ROW` | `map(string, dyn)`, keyed by field name |

- A nullable scalar column is a CEL wrapper type, so a policy can test it: `temp != null && temp > 80`. Without the test, a NULL value gives an evaluation error.
- A nullable `ARRAY`, `MAP` or `ROW` column is `dyn`. A policy can test it with `== null`, but the compiler does not check its element types.
- `TIMESTAMP` and `DATE` have no time zone, so they are read as UTC. A date column compares at midnight UTC, not at midnight in local time: `installed_on < timestamp("2025-06-01T00:00:00Z")`. To compare in another time zone, convert the column in SQL first.
- Columns of other types, such as `TIME` and `INTERVAL YEAR TO MONTH`, are not variables, because CEL has no type for them. A policy that reads one fails with an error that names the column type, for example: `Column 'opens_at' has the type TIME(0), which a CEL policy cannot read. Convert it in SQL before cel_evaluate, for example to a STRING.`
- An int and a double compare with each other: `amount >= 100` works for a `DOUBLE` column. In arithmetic, write a double literal with a double column: `amount + 1.0`.
- The CEL standard library and its macros (`has`, `all`, `exists`, `exists_one`, `map`, `filter`) are available. CEL extensions are not enabled.
- A policy has no clock function. It reads time only from its input columns, so a replay gives the same result.

## Output

The output contains all input columns, followed by these appended columns, followed by the framework's `rowtime` column when `on_time` is given:

| Column | Type | Value |
|---|---|---|
| `matched` | `BOOLEAN` | The result of the policy. NULL when the policy fails or is NULL. |
| `error` | `STRING` | Why the policy failed to compile or to evaluate. NULL otherwise. |

| Case | `matched` | `error` |
|---|---|---|
| The policy returns a boolean | the boolean | NULL |
| The policy does not compile, for example an unknown column or a type error | NULL | the compile error |
| The evaluation fails, for example a comparison with a NULL value | NULL | the evaluation error |
| The policy is NULL, for example no policy version matches a `LEFT JOIN` | NULL | NULL |

A failed policy never fails the job. Filter or alert on `error IS NOT NULL` to find bad policies.

## Planning errors

The call fails during planning when:

- `policy` names no column, more than one column, a missing column, or a column that is not a string.
- The input already has a column named `matched` or `error`.
- The input is not insert-only.
- The input has an event-time attribute and `on_time` does not name it.

## Planning warning

When the input has columns that no policy can read, the planner logs one warning for them, for example when SQRL compiles the script:

```text
cel_evaluate: policies cannot read these columns, because CEL has no type for them: opens_at (TIME(0)). Convert them in SQL before cel_evaluate to make them readable.
```

The job still starts. Only a policy that reads such a column fails, at runtime, with the error in the `error` column.

## Runtime

- Each policy text compiles once per parallel instance. The compiled program, or the compile error, is cached for the 1000 most recently used policies.
- The input has row semantics, so the function does not shuffle rows by key. It keeps no state and registers no timers.
- CEL and its dependencies (Guava, Protobuf, ANTLR, RE2/J, ThreeTen-Extra) are shaded and relocated into this module's JAR, so they cannot conflict with other versions on the classpath.
