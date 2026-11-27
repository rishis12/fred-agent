from pyspark.sql import SparkSession


class GoldCheckError(Exception):
    """Raised if something goes wrong."""


def _row_count(spark: SparkSession, table: str) -> int:
    """Row count of the table, we will use this to compare the size of the table before and after """
    if not spark.catalog.tableExists(table):
        return 0
    return spark.table(table).count()


def build_metrics(spark: SparkSession, catalog: str) -> dict:
    """Rebuild gold.metrics from silver, returns the number of rows before and after. 
    """
    table = f"{catalog}.gold.metrics"
    rows_before = _row_count(spark, table)

    spark.sql(f"""
        CREATE OR REPLACE TABLE {table}
        AS
        WITH current_obs AS (
          SELECT
            o.series_id,
            CASE WHEN s.frequency IN ('D', 'W') THEN trunc(o.date, 'MM')
                 ELSE o.date END                                AS period,
            o.value,
            s.units,
            s.frequency                                         AS source_frequency,
            CASE WHEN s.frequency IN ('D', 'W') THEN 'M'
                 ELSE s.frequency END                           AS frequency
          FROM {catalog}.silver.observations AS o
          JOIN {catalog}.silver.series       AS s
            ON o.series_id = s.series_id
          WHERE o.is_current
            AND o.value IS NOT NULL
        ),
        periodized AS (
          SELECT
            series_id,
            period,
            AVG(value) AS value,
            COUNT(*)   AS n_obs,
            units,
            source_frequency,
            frequency
          FROM current_obs
          GROUP BY series_id, period, units, source_frequency, frequency
        ),
        with_prior AS (
          SELECT
            *,
            LAG(value) OVER (PARTITION BY series_id ORDER BY period) AS prior_value
          FROM periodized
        )
        SELECT
          c.series_id,
          c.period,
          c.value,
          c.n_obs,
          c.prior_value,
          c.value - c.prior_value                              AS chg_abs,
          (c.value / NULLIF(c.prior_value, 0) - 1) * 100       AS chg_pct,
          y.value                                              AS yoy_value,
          c.value - y.value                                    AS yoy_abs,
          (c.value / NULLIF(y.value, 0) - 1) * 100             AS yoy_pct,
          c.units,
          c.source_frequency,
          c.frequency,
          current_timestamp()                                  AS computed_at
        FROM with_prior AS c
        LEFT JOIN periodized AS y
          ON  y.series_id = c.series_id
          AND y.period    = add_months(c.period, -12)
    """)

    rows_after = _row_count(spark, table)

    if rows_after == 0:
        raise GoldCheckError(f"{table} is empty after rebuild")
    if rows_after < rows_before:
        raise GoldCheckError(
            f"{table} shrank from {rows_before} to {rows_after} rows"
        )

    return {"rows_before": rows_before, "rows_after": rows_after}