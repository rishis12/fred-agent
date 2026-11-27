from pyspark.sql import SparkSession

def build_series_source(spark, catalog: str) -> None:
    """Create the temp view command"""
    #we are not hardcoding catalogue because if we have a dev branch and prod branch we dont always want to push 
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW series_source AS
        WITH ranked AS (
          SELECT
            series_id,
            payload,
            pulled_at,
            ROW_NUMBER() OVER (
              PARTITION BY series_id
              ORDER BY pulled_at DESC, run_id DESC 
            ) AS rn
          FROM {catalog}.bronze.raw_series_metadata  
        )
        SELECT
          series_id,
          payload:seriess[0].title                AS title,
          payload:seriess[0].units                AS units,
          payload:seriess[0].frequency_short      AS frequency,
          payload:seriess[0].seasonal_adjustment  AS seasonal_adjustment,
          payload:seriess[0].notes                AS notes,
          'FRED'                                  AS source,
          to_timestamp(payload:seriess[0].last_updated, 'yyyy-MM-dd HH:mm:ssX') AS last_updated,
          concat_ws(' | ', title, units, frequency) AS embed_text,
          current_timestamp()                     AS updated_at
        FROM ranked
        WHERE rn = 1
    """)


def merge_series(spark, catalog: str) -> dict:
    """merge query for the temp from above """
    build_series_source(spark, catalog)

    result = spark.sql(f"""
        MERGE INTO {catalog}.silver.series AS t
        USING series_source AS src
        ON t.series_id = src.series_id
        WHEN MATCHED AND src.last_updated > t.last_updated THEN
          UPDATE SET *
        WHEN NOT MATCHED THEN
          INSERT *
    """).collect()[0]

    return {
        "inserted": result["num_inserted_rows"],
        "updated": result["num_updated_rows"],
    }