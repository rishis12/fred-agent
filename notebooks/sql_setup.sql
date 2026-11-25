-- -- create catalogue and bronze silver and gold schemas for the pipeline 

CREATE CATALOG IF NOT EXISTS fred;

CREATE SCHEMA IF NOT EXISTS fred.bronze;
CREATE SCHEMA IF NOT EXISTS fred.silver;
CREATE SCHEMA IF NOT EXISTS fred.gold;
CREATE SCHEMA IF NOT EXISTS fred.ops;

SHOW SCHEMAS IN fred; --show all schemas 

--create the first bronze table to hold raw data 
CREATE TABLE IF NOT EXISTS fred.bronze.raw_observations (
  series_id      STRING    NOT NULL,
  payload        STRING,
  request_params STRING,
  pulled_at      TIMESTAMP NOT NULL,
  run_id         STRING    NOT NULL
)

--create the second bronze table to hold raw metadata 
CREATE TABLE IF NOT EXISTS fred.bronze.raw_series_metadata (
  series_id      STRING    NOT NULL,
  payload        STRING,
  pulled_at      TIMESTAMP NOT NULL,
  run_id         STRING    NOT NULL
); 
-- make the bronze tables add only to avoid accidentally messing with ground truth 
ALTER TABLE fred.bronze.raw_observations    SET TBLPROPERTIES ('delta.appendOnly' = 'true');
ALTER TABLE fred.bronze.raw_series_metadata SET TBLPROPERTIES ('delta.appendOnly' = 'true');

--show new created bronze tables  
DESCRIBE TABLE EXTENDED fred.bronze.raw_observations;

--silver tables 
-- table 1 series data
CREATE TABLE IF NOT EXISTS fred.silver.series (
  series_id           STRING    NOT NULL,
  title               STRING,
  units               STRING,
  frequency           STRING,
  seasonal_adjustment STRING,
  notes               STRING,
  source              STRING,
  last_updated        TIMESTAMP,
  embed_text          STRING,
  updated_at          TIMESTAMP NOT NULL,
  CONSTRAINT series_pk PRIMARY KEY (series_id) --primmary key for the table 
)
--this is to allow for changing data to be allowed because this is a silver table   
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- silver table 2   
CREATE TABLE IF NOT EXISTS fred.silver.observations (
  series_id      STRING    NOT NULL,
  date           DATE      NOT NULL,
  value          DOUBLE,                -- NULL when '.'
  realtime_start DATE      NOT NULL,
  realtime_end   DATE      NOT NULL,    -- 9999-12-31 for current observations so not nul
  is_current     BOOLEAN   NOT NULL, 
  ingested_at    TIMESTAMP NOT NULL,
  -- to identify specific data entries 
  CONSTRAINT observations_pk PRIMARY KEY (series_id, date, realtime_start),  
  -- foreign key to silver table 1 to ensure no orphans 
  CONSTRAINT observations_series_fk FOREIGN KEY (series_id) REFERENCES fred.silver.series
)

--this checks to see if the realtime range is valid (startime is before the endtime)
ALTER TABLE fred.silver.observations DROP CONSTRAINT IF EXISTS valid_realtime_range;
ALTER TABLE fred.silver.observations ADD CONSTRAINT valid_realtime_range
  CHECK (realtime_start <= realtime_end);

--this checks if is_current and realtime_end are consistent 
ALTER TABLE fred.silver.observations DROP CONSTRAINT IF EXISTS current_flag_matches_end;
ALTER TABLE fred.silver.observations ADD CONSTRAINT current_flag_matches_end
  CHECK (is_current = (realtime_end = DATE'9999-12-31'));

--check tables 
SHOW TABLES IN fred.silver; 
DESCRIBE TABLE EXTENDED fred.silver.series;
DESCRIBE TABLE EXTENDED fred.silver.observations;

--table for ops, storing the run log to check status 
CREATE TABLE IF NOT EXISTS fred.ops.run_log(
  run_id         STRING    NOT NULL,
  start_time     TIMESTAMP NOT NULL,
  finish_time    TIMESTAMP,
  series_checked INT       NOT NULL, 
  series_updated INT,
  rows_written   INT, 
  run_status     STRING    NOT NULL,
  error_message  STRING, 
 CONSTRAINT run_log_pk PRIMARY KEY (run_id)
)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
--to set the run_status kind of like an ENUM 
ALTER TABLE fred.ops.run_log DROP CONSTRAINT IF EXISTS valid_run_status;
ALTER TABLE fred.ops.run_log ADD CONSTRAINT valid_run_status
  CHECK (run_status IN ('running', 'success', 'failed', 'partial'));


  --table for ops, storing the run log to check status 
CREATE TABLE IF NOT EXISTS fred.ops.quarantine (
  quarantine_id   STRING    NOT NULL,
  run_id          STRING    NOT NULL,
  raw_record      STRING    NOT NULL,
  source_table    STRING    NOT NULL,
  check_name      STRING    NOT NULL,
  reason          STRING,
  series_id       STRING,                 
  quarantined_at  TIMESTAMP NOT NULL,
  resolved_at     TIMESTAMP,              
  CONSTRAINT quarantine_pk PRIMARY KEY (quarantine_id), 
  CONSTRAINT quarantine_run_fk FOREIGN KEY (run_id) REFERENCES fred.ops.run_log
);
--check values
SHOW TABLES IN fred.ops; 
DESCRIBE TABLE EXTENDED fred.ops.run_log;
DESCRIBE TABLE EXTENDED fred.ops.quarantine;




--Silver merge for series tbale  
/*this is a big daddy window function: it splits all bronze rows into partitions of series_id. 
then, it sorts by pulled_at time with the most recent ones at the top 
and then again by run_id (not orderable but is deterministic and reproducable )
*/

--temporary view, which is a temporarily saved query, named as series_source 
CREATE OR REPLACE TEMP VIEW series_source AS
WITH ranked AS (
  SELECT
    series_id,
    payload,
    pulled_at,
    ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY pulled_at DESC, run_id DESC) AS rn 
  FROM fred.bronze.raw_series_metadata
)
SELECT
  --now we query the top row of each series_id of the ranked function for all of the relevant information 
  series_id,
  payload:seriess[0].title                AS title,
  payload:seriess[0].units                AS units,
  payload:seriess[0].frequency_short      AS frequency,
  payload:seriess[0].seasonal_adjustment  AS seasonal_adjustment,
  payload:seriess[0].notes                AS notes,
  'FRED'                                  AS source,
  to_timestamp(payload:seriess[0].last_updated, 'yyyy-MM-dd HH:mm:ssX') AS last_updated,
  concat_ws(' | ',title,units,frequency)  AS embed_text,  
  current_timestamp()                     AS updated_at
FROM ranked
WHERE rn = 1;
MERGE INTO fred.silver.series AS t
USING series_source AS src     
ON t.series_id = src.series_id
WHEN MATCHED AND src.last_updated > t.last_updated THEN --is src more recent if so update the set, handles updates as well 
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;



--duplicate series check

SELECT series_id, COUNT(*) AS n
FROM fred.silver.series
GROUP BY series_id
HAVING COUNT(*) > 1;

--silver observation table
CREATE OR REPLACE TEMP VIEW observations_source AS
WITH ranked AS (
  SELECT
    series_id,
    payload,
    request_params,
    RANK() OVER (PARTITION BY series_id ORDER BY pulled_at DESC, run_id DESC) AS rnk --same as the series table 
  FROM fred.bronze.raw_observations
),
latest AS (
  SELECT series_id, payload, request_params  -- this is just grabbing the top row from the original window function
  FROM ranked
  WHERE rnk = 1
),
exploded AS (
  SELECT
    series_id,
    request_params:realtime_start IS NULL AS current_only,  --  so the payload only has today's version 
    explode(  --exploding functions from databrick sql
      from_json(
        payload:observations,  -- grab obeservations part out of the payload 
        'ARRAY<STRUCT<realtime_start: STRING, realtime_end: STRING, date: STRING, value: STRING>>' --structure data as an array  
      )
    ) AS obs
  FROM latest
),
cleaned AS (
  SELECT  --code to cast all of the tables properly 
    series_id,
    TRY_CAST(obs.date AS DATE) AS date,
    CASE WHEN obs.value = '.' THEN NULL
         ELSE TRY_CAST(obs.value AS DOUBLE) END              AS value,
    CASE WHEN current_only THEN TRY_CAST(obs.date AS DATE)
         ELSE TRY_CAST(obs.realtime_start AS DATE) END       AS realtime_start,
    CASE WHEN current_only THEN DATE'9999-12-31'
         ELSE TRY_CAST(obs.realtime_end AS DATE) END         AS realtime_end,
    CASE
      WHEN TRY_CAST(obs.date AS DATE) IS NULL      THEN 'bad_date'
      WHEN obs.value = '.'                         THEN 'missing'
      WHEN TRY_CAST(obs.value AS DOUBLE) IS NULL   THEN 'bad_value'
      ELSE 'ok'
    END                                                      AS status,
    to_json(obs)                                             AS raw_record
  FROM exploded
)
SELECT
  series_id,
  date,
  value,
  realtime_start,
  realtime_end,
  realtime_end = DATE'9999-12-31'  AS is_current,
  current_timestamp()              AS ingested_at
FROM cleaned
WHERE status IN ('ok', 'missing');   -- bad rows go to quarantine instead 
SELECT series_id, date, realtime_start, COUNT(*) AS n --double check if thereare any duplicates 
FROM observations_source
GROUP BY series_id, date, realtime_start
HAVING COUNT(*) > 1;
MERGE INTO fred.silver.observations AS t --code to merge bronze observation to 
USING observations_source AS src
ON  t.series_id      = src.series_id
AND t.date           = src.date
AND t.realtime_start = src.realtime_start
WHEN MATCHED AND (
     t.realtime_end <> src.realtime_end --if the tables match, and the end times are not equal
  OR NOT (t.value <=> src.value) -- or the values are different nullsafe equal , an update needs to occur 
) THEN UPDATE SET
  t.value        = src.value,  
  t.realtime_end = src.realtime_end,
  t.is_current   = src.is_current,
  t.ingested_at  = src.ingested_at
WHEN NOT MATCHED THEN
  INSERT *;