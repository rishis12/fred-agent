from pyspark.sql import SparkSession

#turns all of the rows from the DataFrames data type and then turnt it into python dicts
def _rows(spark: SparkSession, sql: str, args: dict | None = None) -> list[dict]:
    return [r.asDict() for r in spark.sql(sql, args=args or {}).collect()]


# 1. find_series
def find_series(spark: SparkSession, catalog: str, query: str) -> dict:
    """Keyword search over tracked series. Falls back to the full catalog if nothing matches."""
    matches = _rows(
        spark,
        f"""
        SELECT series_id, title, units, frequency, seasonal_adjustment
        FROM {catalog}.silver.series
        WHERE series_id ILIKE :pattern
           OR title     ILIKE :pattern
           OR notes     ILIKE :pattern
        ORDER BY series_id
        """,
        {"pattern": f"%{query.strip()}%"},
    )
    if matches:
        return {"query": query, "matched": True, "series": matches}

    all_series = _rows(
        spark,
        f"""
        SELECT series_id, title, units, frequency, seasonal_adjustment
        FROM {catalog}.silver.series
        ORDER BY series_id
        """,
    )
    return {
        "query": query,
        "matched": False,
        "note": "No keyword match. This is the full list of tracked series; pick the relevant one.",
        "series": all_series,
    }


FIND_SERIES_SCHEMA = {
    "type": "function",
    "function": {
        "name": "find_series",
        "description": (
            "Search the tracked FRED series by keyword (matches series_id, title and notes). "
            "Use this first when the user describes a concept (e.g. 'inflation', 'jobs', "
            "'10-year yield') instead of giving a series_id. If nothing matches, the full "
            "list of tracked series is returned so you can choose the right one."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Keyword or short phrase, e.g. 'employment' or 'treasury'.",
                }
            },
            "required": ["query"],
        },
    },
}