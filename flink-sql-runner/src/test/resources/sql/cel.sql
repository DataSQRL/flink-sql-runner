-- Runs the CEL functions from the relocated classes in the runner image.
-- Each reading carries its own policy. The print sink writes one row per reading. A CEL error
-- spans several lines, so the single-line columns come first.

CREATE TEMPORARY FUNCTION cel_evaluate AS 'com.datasqrl.flinkrunner.stdlib.cel.cel_evaluate';
CREATE TEMPORARY FUNCTION cel_check AS 'com.datasqrl.flinkrunner.stdlib.cel.cel_check';

CREATE TEMPORARY VIEW readings_with_policy AS
SELECT * FROM (VALUES
    ('d1', 90, 'ACTIVE', 'temp > 80 && status == "ACTIVE"'),
    ('d2', 70, 'ACTIVE', 'temp > 80 && status == "ACTIVE"'),
    ('d3', 90, 'ACTIVE', 'tmp > 80'),
    ('d4', 90, 'ACTIVE', 'temp >')
  ) AS readings (device, temp, status, policy);

CREATE TABLE cel_results (
    device STRING,
    grammar_error STRING,
    cel_matched BOOLEAN,
    cel_error STRING,
    policy_error STRING
) WITH (
    'connector' = 'print',
    'print-identifier' = 'CEL_RESULT'
);

INSERT INTO cel_results
SELECT device,
       cel_check(policy),
       cel_matched,
       cel_error,
       cel_check(policy, 'ROW<device STRING, temp INT, status STRING>')
FROM cel_evaluate(input => TABLE readings_with_policy, policy => DESCRIPTOR(policy));
