# DuckDB query connector

A lookup-only table, `duckdb-query`. Each lookup takes the `query` key, runs it in an embedded DuckDB on the TaskManager, and returns the result rows as the lookup result.

```sql
SET 'table.exec.async-lookup.timeout' = '25 min';

CREATE TABLE duck (
  query STRING,
  output_path STRING,
  record_id STRING,
  amount DECIMAL(10, 2),
  query_execution ROW<timeMs BIGINT, numRecords BIGINT, numFiles BIGINT, fileSizeBytes BIGINT, errorMsg STRING> METADATA FROM 'execution'
) WITH (
  'connector' = 'duckdb-query',
  'duckdb.memory_limit' = '20GB',
  'duckdb.threads' = '8',
  'query.timeout' = '10 min'
);

SELECT r.*
FROM requests q
JOIN duck FOR SYSTEM_TIME AS OF q.proc_time AS r
  ON r.query = q.sql AND r.output_path = '';
```

The `SET` is there because of the 10 minute `query.timeout`: Flink's own lookup timeout defaults to 3 minutes and would fail the job first (see [Flink settings](#flink-settings)).

## Columns

| Column | Required | Role |
| --- | --- | --- |
| `query STRING` | yes | The query to run. The join must have an equality condition on it. |
| `output_path STRING` | no | When the key holds a non-empty path, the result is written to `<path>/data_0.parquet` and the lookup returns no result rows. |
| any other column | | A lookup key column is copied from the key. Any other column gets the result column of the same name, ignoring case (the first one if the result has duplicates), or NULL if the result has none. It must be nullable. |

The statistics and the error of each query are a metadata column, which a table declares under any name:

| Metadata key | Type | Content |
| --- | --- | --- |
| `execution` | `ROW<timeMs BIGINT, numRecords BIGINT, numFiles BIGINT, fileSizeBytes BIGINT, errorMsg STRING>` | Filled on one extra row per lookup, which has only the key columns and this column set. NULL on the result rows. |

Result values are converted to the column type: all numeric types (narrowing fails instead of overflowing), STRING (any DuckDB value, as text), BOOLEAN, DATE, TIME, TIMESTAMP, TIMESTAMP_LTZ (a DuckDB `TIMESTAMP` without time zone is read as UTC), BYTES, ARRAY, MAP and ROW (fields matched by name). A NULL inside an ARRAY, MAP or ROW fails the query where the column type says NOT NULL, as does a struct without a NOT NULL field. Planning fails for a result column of any other type. The TaskManager JVM has to run in UTC, as it does in the runner image.

When the table declares the `execution` column, a failed query returns only the execution row, with DuckDB's message in `errorMsg`. Without it, a failed query fails the job. The table's declaration decides this, not whether a query selects the column. A fatal error of DuckDB always fails the job, and the restarted task opens a new database.

An export replaces `<output_path>/data_0.parquet` and leaves other files in that directory alone. On S3 the file appears only when its upload has completed, so readers never see a partial file, and a failed export keeps the earlier file. A killed TaskManager leaves an incomplete upload behind, which a bucket lifecycle rule (`AbortIncompleteMultipartUpload`) cleans up. On a local disk the file is written in place.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `database` | `default` | Name of the DuckDB database the table runs its queries in (see [The DuckDB database](#the-duckdb-database)). |
| `duckdb.<setting>` | | Any DuckDB setting, set when the database opens, e.g. `'duckdb.memory_limit' = '20GB'`. Settings that DuckDB keeps per connection, such as `search_path`, are set on every query connection, after `init-sql`. A setting that DuckDB only accepts at startup, such as `allow_unsigned_extensions`, fails the open. |
| `init-sql` | | Statements run once when the database opens, after the settings. A `USE` there does not reach the queries: set `duckdb.search_path` or `duckdb.schema` for that. |
| `aws.credential-chain` | `false` | Enterprise only. Create the secret `aws_credential_chain` before `init-sql` runs. |
| `aws.region` | | Enterprise only. Region of that secret. |
| `aws.s3-endpoint` | | Enterprise only. Endpoint URL of that secret. |
| `query.max-rows` | `100000` | A query that returns more rows fails. Not applied to exports. `0` disables it. |
| `query.max-concurrent` | `2` | Queries that run at once in one database. Further lookups wait in a queue. |
| `query.timeout` | `90 s` | Enterprise only. How long one attempt of a query may run before it is cancelled. Waiting for a free query thread does not count. `0` disables it. |
| `query.max-age` | `0` | Enterprise only. A lookup whose `query_timestamp_millis` key is older than this when a query thread picks it up fails without running. `0` disables it. Needs a `query_timestamp_millis BIGINT` column with the epoch milliseconds when the lookup was scheduled as a join key, and the `execution` column. |
| `query.cancel-memory-percent` | `0` | Enterprise only. Cancel the running queries when the container's memory use stays at or above this percent of its cgroup limit for two samples 250 ms apart. `0` disables it. |
| `profiling.enabled` | `false` | Enterprise only. Write a DuckDB JSON profile and memory diagnostics of each query to `profiling.directory`. |
| `profiling.directory` | `/tmp` | Enterprise only. Where the profiles go. |

The enterprise options need the DataSQRL Enterprise extension. Without it, a table that sets them still compiles and runs, and its lookup function logs a warning that names them.

## The DuckDB database

All lookup tables of a TaskManager with the same `database` name share one in-memory database, so `memory_limit`, `threads` and `query.max-concurrent` apply to all of them together. They have to set the same options; only `query.max-rows`, `query.timeout` and `query.max-age` may differ per table. A table that sets another option differently fails the job when its lookup function opens, with a message that lists the options. To run two databases, give the tables different `database` names and size each `duckdb.memory_limit` so that both fit. The names are per JVM, so two jobs on one TaskManager of a session cluster share a database when they use the same name.

The connector sets `preserve_insertion_order` to `false`, which takes less memory for queries without `ORDER BY`, and `TimeZone` to `UTC`. A table's `duckdb.<setting>` replaces either. Otherwise DuckDB's defaults apply, which are sized for a machine of its own: set `duckdb.memory_limit` and `duckdb.threads` to what the TaskManager can spare (see [Flink settings](#flink-settings) for how to reserve that memory), and `duckdb.temp_directory` to a disk with room for spills. Some extensions allocate memory that `memory_limit` does not track (Iceberg manifest and delete-file data are the known case), so leave headroom.

DuckDB loads a core extension the first time a query needs it. The runner image has `iceberg`, `avro`, `httpfs` and `aws` installed in `/opt/duckdb_extensions` (`$DUCKDB_EXTENSIONS_DIR`, the default of `duckdb.extension_directories`), so these load without network access. With that default, a query that needs another core extension fails instead of downloading it; set `'duckdb.autoinstall_known_extensions' = 'true'` to allow the download. To add an extension to the image, run `scripts/update-duckdb-extension-checksums.sh iceberg avro httpfs aws <name>` and build the image again: it installs every extension that `duckdb-extensions.sha256` lists. Extensions from third-party repositories need an `INSTALL` and `LOAD` in `init-sql`, here `hashfuncs` from Query.Farm:

```sql
'init-sql' = 'SET allow_extension_repositories = ''allowed''; CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm WITH PREFIX ''https://duckdb-extensions.query.farm''; INSTALL hashfuncs FROM query_farm; LOAD hashfuncs FROM query_farm'
```

DuckDB has to be in Flink's `lib/` directory, as it is in the runner image, and not in the job jar.

## Flink settings

Flink fails the job when a lookup takes longer than `table.exec.async-lookup.timeout` (default 3 minutes), which includes waiting in the connector's queue and a retry. It does not stop the DuckDB query, and the restarted job runs the lookup again. With the enterprise extension, set it above two attempts of `query.timeout`; without the extension, it is the only limit on how long a query runs. `table.exec.async-lookup.output-mode: ALLOW_UNORDERED` lets a fast query's rows overtake a slow one's.

DuckDB allocates its memory natively, and Flink's memory model does not count it. When `taskmanager.memory.process.size` equals the container's memory, as it does under the Flink Kubernetes operator, a `memory_limit` of `20GB` comes on top of it and the container is OOM-killed. Reserve the memory in `taskmanager.memory.task.off-heap.size`, which is part of the process size: the `memory_limit` of every database, plus headroom for what DuckDB does not track. Flink does not enforce that size, it only leaves less for the heap.

Managed memory takes another 40% of Flink's memory by default, and Flink rejects a configuration where the two leave no room for the heap. The RocksDB and ForSt state backends, window aggregations, batch operators and Python UDFs use managed memory. Lower `taskmanager.memory.managed.fraction` for a job that has none of them. Both are TaskManager options, so they go in the cluster's Flink configuration and not in a `SET`.

## Extensions

A jar in Flink's `lib/` directory can add behavior to the connector's databases, such as timeouts and retries, by implementing [`DuckDbQueryExtension`](src/main/java/com/datasqrl/flinkrunner/connector/duckdb/DuckDbQueryExtension.java) and listing the class in `META-INF/services/com.datasqrl.flinkrunner.connector.duckdb.DuckDbQueryExtension`. At most one extension may be present.

The lookup of the extension and its version check are in [`connector-extension-api`](../connector-extension-api), which other connectors can use for a hook of their own. A hook interface extends `ConnectorExtension` and has its own `API_VERSION` and its own `META-INF/services` file, so one jar can extend several connectors.

## Things to know

- The connector runs whatever SQL the key holds, with the TaskManager's file system and AWS permissions. Feed it trusted queries only.
- DuckDB cannot stop every query at once. A query that was failed, for example by a timeout, keeps its query thread until DuckDB returns, which can take minutes for a stuck S3 read.
- Closing the database ends the lookups that are still queued or running without a result, and waits at most 30 seconds for DuckDB to stop their queries. After that the database closes in the background and keeps its memory until they return; a database that opens meanwhile logs an error that names it. A job that is stopped with a savepoint has the inputs of those lookups in the savepoint, and looks them up again when it starts from it.
