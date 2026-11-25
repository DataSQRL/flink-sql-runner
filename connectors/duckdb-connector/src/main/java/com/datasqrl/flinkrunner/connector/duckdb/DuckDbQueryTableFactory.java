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
package com.datasqrl.flinkrunner.connector.duckdb;

import com.google.auto.service.AutoService;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

/**
 * Factory of the {@code duckdb-query} lookup connector.
 *
 * <p>Options that start with {@value #DUCKDB_SETTING_PREFIX} are DuckDB settings. The enterprise
 * options, {@code query.timeout}, {@code query.max-age}, {@code query.cancel-memory-percent} and
 * the {@code aws} and {@code profiling} options, are declared and validated here and implemented by
 * a {@link DuckDbQueryExtension}: the first two apply to one query, the others to the database.
 */
@AutoService(Factory.class)
public final class DuckDbQueryTableFactory implements DynamicTableSourceFactory {

  public static final String IDENTIFIER = "duckdb-query";

  public static final String DUCKDB_SETTING_PREFIX = "duckdb.";

  public static final ConfigOption<String> DATABASE =
      ConfigOptions.key("database")
          .stringType()
          .defaultValue("default")
          .withDescription(
              "Name of the embedded DuckDB database that the table runs its queries in. Tables"
                  + " with the same name share one database per TaskManager.");

  public static final ConfigOption<Duration> QUERY_TIMEOUT =
      ConfigOptions.key("query.timeout")
          .durationType()
          .defaultValue(Duration.ofSeconds(90))
          .withDescription(
              "Enterprise only. How long one query attempt may run before it is cancelled."
                  + " Waiting for a free query thread does not count. 0 disables the timeout.");

  public static final ConfigOption<Long> QUERY_MAX_ROWS =
      ConfigOptions.key("query.max-rows")
          .longType()
          .defaultValue(100_000L)
          .withDescription(
              "A query that returns more rows fails, and DuckDB stops it. Does not apply to"
                  + " output_path exports. 0 disables the limit.");

  public static final ConfigOption<Duration> QUERY_MAX_AGE =
      ConfigOptions.key("query.max-age")
          .durationType()
          .defaultValue(Duration.ZERO)
          .withDescription(
              "Enterprise only. Lookups whose query_timestamp_millis key is older than this when"
                  + " a query thread picks them up fail without running. 0 disables the check."
                  + " Needs query_timestamp_millis as a join key and the execution metadata"
                  + " column.");

  public static final ConfigOption<Integer> QUERY_MAX_CONCURRENT =
      ConfigOptions.key("query.max-concurrent")
          .intType()
          .defaultValue(2)
          .withDescription(
              "How many queries run at once in one DuckDB database (one per TaskManager and"
                  + " database name). Further lookups wait in a queue.");

  public static final ConfigOption<Integer> QUERY_CANCEL_MEMORY_PERCENT =
      ConfigOptions.key("query.cancel-memory-percent")
          .intType()
          .defaultValue(0)
          .withDescription(
              "Enterprise only. Cancel the running queries when the container's cgroup memory use"
                  + " reaches this percent of its limit in two samples 250 ms apart. 0 disables"
                  + " it.");

  public static final ConfigOption<String> INIT_SQL =
      ConfigOptions.key("init-sql")
          .stringType()
          .noDefaultValue()
          .withDescription(
              "SQL statements run once when the database opens, after the settings, e.g. an ATTACH"
                  + " of an Iceberg catalog or the INSTALL and LOAD of an extension that DuckDB does"
                  + " not autoload.");

  public static final ConfigOption<Boolean> AWS_CREDENTIAL_CHAIN =
      ConfigOptions.key("aws.credential-chain")
          .booleanType()
          .defaultValue(false)
          .withDescription(
              "Enterprise only. Create the secret 'aws_credential_chain' before init-sql runs.");

  public static final ConfigOption<String> AWS_REGION =
      ConfigOptions.key("aws.region")
          .stringType()
          .noDefaultValue()
          .withDescription("Enterprise only. Region of the aws.credential-chain secret.");

  public static final ConfigOption<String> AWS_S3_ENDPOINT =
      ConfigOptions.key("aws.s3-endpoint")
          .stringType()
          .noDefaultValue()
          .withDescription("Enterprise only. Endpoint URL of the aws.credential-chain secret.");

  public static final ConfigOption<Boolean> PROFILING_ENABLED =
      ConfigOptions.key("profiling.enabled")
          .booleanType()
          .defaultValue(false)
          .withDescription(
              "Enterprise only. Write a DuckDB JSON profile and memory diagnostics of every query"
                  + " to profiling.directory.");

  public static final ConfigOption<String> PROFILING_DIRECTORY =
      ConfigOptions.key("profiling.directory")
          .stringType()
          .defaultValue("/tmp")
          .withDescription(
              "Enterprise only. Directory of the profiles, cycling through profile-0..100.json.");

  /** The enterprise options that apply to a whole database. */
  private static final List<ConfigOption<?>> DATABASE_ENTERPRISE_OPTIONS =
      List.of(
          QUERY_CANCEL_MEMORY_PERCENT,
          AWS_CREDENTIAL_CHAIN,
          AWS_REGION,
          AWS_S3_ENDPOINT,
          PROFILING_ENABLED,
          PROFILING_DIRECTORY);

  /** The enterprise options that apply to one query. */
  private static final List<ConfigOption<?>> QUERY_ENTERPRISE_OPTIONS =
      List.of(QUERY_TIMEOUT, QUERY_MAX_AGE);

  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    return Set.of();
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    return Set.of(
        DATABASE,
        QUERY_TIMEOUT,
        QUERY_MAX_ROWS,
        QUERY_MAX_AGE,
        QUERY_MAX_CONCURRENT,
        QUERY_CANCEL_MEMORY_PERCENT,
        INIT_SQL,
        AWS_CREDENTIAL_CHAIN,
        AWS_REGION,
        AWS_S3_ENDPOINT,
        PROFILING_ENABLED,
        PROFILING_DIRECTORY);
  }

  @Override
  public DynamicTableSource createDynamicTableSource(Context context) {
    var helper = FactoryUtil.createTableFactoryHelper(this, context);
    helper.validateExcept(DUCKDB_SETTING_PREFIX);
    var options = helper.getOptions();

    var settings = new HashMap<String, String>();
    context
        .getCatalogTable()
        .getOptions()
        .forEach(
            (key, value) -> {
              if (key.startsWith(DUCKDB_SETTING_PREFIX)) {
                settings.put(key.substring(DUCKDB_SETTING_PREFIX.length()), value);
              }
            });

    var maxRows = options.get(QUERY_MAX_ROWS);
    if (maxRows < 0) {
      throw new ValidationException("query.max-rows must not be negative");
    }
    int cancelMemoryPercent = options.get(QUERY_CANCEL_MEMORY_PERCENT);
    if (cancelMemoryPercent < 0 || cancelMemoryPercent > 100) {
      throw new ValidationException("query.cancel-memory-percent must be between 0 and 100");
    }

    DuckDbConfig config;
    try {
      config =
          new DuckDbConfig(
              options.get(DATABASE),
              settings,
              options.getOptional(INIT_SQL).orElse(null),
              options.get(QUERY_MAX_CONCURRENT),
              databaseEnterpriseOptions(options));
    } catch (IllegalArgumentException e) {
      throw new ValidationException(
          "Invalid options of duckdb-query table "
              + context.getObjectIdentifier().asSummaryString()
              + ": "
              + e.getMessage(),
          e);
    }

    return new DuckDbQueryTableSource(
        QueryTableSchema.of((RowType) context.getPhysicalRowDataType().getLogicalType()),
        config,
        maxRows,
        queryEnterpriseOptions(options));
  }

  /**
   * The enterprise options that the table sets and that apply to its database, by key. Each value
   * is in Flink's text form, so that {@code 'true'} and {@code 'TRUE'} give equal configs.
   */
  @VisibleForTesting
  static Map<String, String> databaseEnterpriseOptions(ReadableConfig options) {
    return optionsSet(options, DATABASE_ENTERPRISE_OPTIONS);
  }

  /**
   * The defaults of the enterprise options that apply to a whole database, in the same text form. A
   * table that leaves one out and a table that spells out its default ask for the same database.
   */
  static Map<String, String> databaseEnterpriseDefaults() {
    var defaults = new Configuration();
    for (var option : DATABASE_ENTERPRISE_OPTIONS) {
      if (option.hasDefaultValue()) {
        setDefault(defaults, option);
      }
    }
    return Map.copyOf(defaults.toMap());
  }

  /** The enterprise options that the table sets and that apply to each of its queries. */
  @VisibleForTesting
  static Map<String, String> queryEnterpriseOptions(ReadableConfig options) {
    return optionsSet(options, QUERY_ENTERPRISE_OPTIONS);
  }

  private static Map<String, String> optionsSet(
      ReadableConfig options, List<ConfigOption<?>> declared) {
    var set = new Configuration();
    for (var option : declared) {
      copyIfSet(options, set, option);
    }
    return Map.copyOf(set.toMap());
  }

  private static <T> void copyIfSet(ReadableConfig from, Configuration to, ConfigOption<T> option) {
    from.getOptional(option).ifPresent(value -> to.set(option, value));
  }

  private static <T> void setDefault(Configuration to, ConfigOption<T> option) {
    to.set(option, option.defaultValue());
  }
}
