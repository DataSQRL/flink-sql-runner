-- LOAD takes an extension from the extension directory of the image. It does not install one.
CREATE TABLE duck (
    query STRING,
    extension_name STRING,
    install_path STRING
) WITH (
    'connector' = 'duckdb-query',
    'init-sql' = 'LOAD iceberg; LOAD avro; LOAD httpfs; LOAD aws'
);

CREATE TABLE loaded_extensions (
    extension_name STRING,
    install_path STRING
) WITH (
    'connector' = 'print',
    'print-identifier' = 'duckdb-extension'
);

INSERT INTO loaded_extensions
SELECT r.extension_name, r.install_path
FROM (
    SELECT q, PROCTIME() AS pt
    FROM (VALUES ('SELECT extension_name, install_path FROM duckdb_extensions() WHERE loaded')) AS t (q)
) q
JOIN duck FOR SYSTEM_TIME AS OF q.pt AS r ON r.query = q.q;
