
from pyspark.sql import SparkSession

class QualityCheckError(Exception):
    """ custom error if there is an usse with any chcek"""

CHECKS = {
    # Look for duplicate keys in the series table 
    "series_duplicate_keys": """
        SELECT COUNT(*) AS n FROM (
          SELECT series_id
          FROM {catalog}.silver.series
          GROUP BY series_id
          HAVING COUNT(*) > 1
        )
    """,
    # Look for duplicate keys in the series table 
    "observations_duplicate_keys": """
        SELECT COUNT(*) AS n FROM (
          SELECT series_id, date, realtime_start
          FROM {catalog}.silver.observations
          GROUP BY series_id, date, realtime_start
          HAVING COUNT(*) > 1
        )
    """,
    # every date must have exactly one current version 
    "one_current_row_per_date": """
        SELECT COUNT(*) AS n FROM (
          SELECT series_id, date
          FROM {catalog}.silver.observations
          GROUP BY series_id, date
          HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
        )
    """,
}


def run_checks(spark: SparkSession, catalog: str) -> dict:
    """Run every check """
    results = {
        name: spark.sql(sql.format(catalog=catalog)).first()["n"]
        for name, sql in CHECKS.items()
    }
    failed = {name: n for name, n in results.items() if n > 0}
    if failed:
        raise QualityCheckError(f"quality checks failed: {failed}")
    return results