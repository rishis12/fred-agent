from pyspark.sql import SparkSession
#See comments for these commands in sql_setup.sql 
OBS_SCHEMA = (
    "ARRAY<STRUCT<realtime_start: STRING, realtime_end: STRING, "
    "date: STRING, value: STRING>>"
)


def build_observations_cleaned(spark: SparkSession, catalog: str) -> None:
    """Temp view"""
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW observations_cleaned AS
        WITH ranked AS (
          SELECT
            series_id,
            payload,
            request_params,
            RANK() OVER (
              PARTITION BY series_id
              ORDER BY pulled_at DESC, run_id DESC
            ) AS rnk
          FROM {catalog}.bronze.raw_observations
        ),
        latest AS (
          SELECT series_id, payload, request_params
          FROM ranked
          WHERE rnk = 1
        ),
        exploded AS (
          SELECT
            series_id,
            request_params:realtime_start IS NULL AS current_only,
            explode(from_json(payload:observations, '{OBS_SCHEMA}')) AS obs
          FROM latest
        )
        SELECT
          series_id,
          TRY_CAST(obs.date AS DATE) AS date,
          CASE WHEN obs.value = '.' THEN NULL
               ELSE TRY_CAST(obs.value AS DOUBLE) END              AS value,
          CASE WHEN current_only THEN TRY_CAST(obs.date AS DATE)
               ELSE TRY_CAST(obs.realtime_start AS DATE) END       AS realtime_start,
          CASE WHEN current_only THEN DATE'9999-12-31'
               ELSE TRY_CAST(obs.realtime_end AS DATE) END         AS realtime_end,
          CASE
            WHEN TRY_CAST(obs.date AS DATE) IS NULL    THEN 'bad_date'
            WHEN obs.value = '.'                       THEN 'missing'
            WHEN TRY_CAST(obs.value AS DOUBLE) IS NULL THEN 'bad_value'
            ELSE 'ok'
          END                                                      AS status,
          to_json(obs)                                             AS raw_record
        FROM exploded
    """)


def merge_observations(spark: SparkSession, catalog: str) -> dict:
    """MERGE good rows (ok/missing) into silver.observations"""
    result = spark.sql(f"""
        MERGE INTO {catalog}.silver.observations AS t
        USING (
          SELECT
            series_id,
            date,
            value,
            realtime_start,
            realtime_end,
            realtime_end = DATE'9999-12-31' AS is_current,
            current_timestamp()             AS ingested_at
          FROM observations_cleaned
          WHERE status IN ('ok', 'missing')
        ) AS src
        ON  t.series_id      = src.series_id
        AND t.date           = src.date
        AND t.realtime_start = src.realtime_start
        WHEN MATCHED AND (
             t.realtime_end <> src.realtime_end
          OR NOT (t.value <=> src.value)
        ) THEN UPDATE SET
          t.value        = src.value,
          t.realtime_end = src.realtime_end,
          t.is_current   = src.is_current,
          t.ingested_at  = src.ingested_at
        WHEN NOT MATCHED THEN
          INSERT *
    """).collect()[0] #collect the first result from the query. the datatype is DataFrame, and collect converts into Rows

    return {
        "inserted": result["num_inserted_rows"],
        "updated": result["num_updated_rows"],
    }


def quarantine_bad_rows(spark: SparkSession, catalog: str, run_id: str) -> int:
    """Insert bad_date/bad_value rows into quarantine log """
    result = spark.sql(
        f"""
        INSERT INTO {catalog}.ops.quarantine
          (quarantine_id, run_id, raw_record, source_table, check_name,
           reason, series_id, quarantined_at, resolved_at)
        SELECT
          uuid(),
          :run_id,
          c.raw_record,
          'bronze.raw_observations',
          c.status,
          CASE c.status
            WHEN 'bad_date' THEN 'date could not be parsed'
            ELSE 'value is not numeric'
          END,
          c.series_id,
          current_timestamp(),
          CAST(NULL AS TIMESTAMP)
        FROM observations_cleaned AS c
        WHERE c.status IN ('bad_date', 'bad_value')
          AND NOT EXISTS (
            SELECT 1
            FROM {catalog}.ops.quarantine AS q
            WHERE q.series_id  = c.series_id
              AND q.raw_record = c.raw_record
              AND q.check_name = c.status
          )
        """,
        args={"run_id": run_id},
    ).collect()[0] #same thing as above 

    return result["num_inserted_rows"]  #number of quarantined rows 
 

def run(spark: SparkSession, catalog: str, run_id: str) -> dict:
    """Full silver.observations step"""
    build_observations_cleaned(spark, catalog)
    counts = merge_observations(spark, catalog)
    counts["quarantined"] = quarantine_bad_rows(spark, catalog, run_id)
    return counts