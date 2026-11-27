import re #regex import 

from pyspark.sql import SparkSession

_KEY_PATTERN = re.compile(r"(api_key=)[^&\s'\"]+", re.IGNORECASE) #used to hide my api key from error messages 


def safe_error(exc: Exception, limit: int = 1000) -> str:
    msg = f"{type(exc).__name__}: {exc}"
    return _KEY_PATTERN.sub(r"\1***", msg)[:limit]
   

def mark_abandoned_runs(spark: SparkSession, catalog: str, older_than_hours: int = 6) -> int:
    #if a run is still running after 6 hours, we just kill it 
    result = spark.sql(
        f"""
        UPDATE {catalog}.ops.run_log
        SET run_status    = 'failed',
            finish_time   = current_timestamp(),
            error_message = :msg
        WHERE run_status = 'running'
          AND start_time < current_timestamp() - make_interval(0, 0, 0, 0, :hours, 0, 0)
        """,
        args={
            "hours": older_than_hours,
            "msg": f"abandoned: still 'running' after {older_than_hours}h",
        },
    ).first()
    return result["num_affected_rows"]


def start_run(spark: SparkSession, catalog: str, run_id: str, series_checked: int) -> None:
    #insert with status running 
    spark.sql(
        f"""
        INSERT INTO {catalog}.ops.run_log
          (run_id, start_time, finish_time, series_checked, series_updated,
           rows_written, run_status, error_message)
        VALUES
          (:run_id, current_timestamp(), CAST(NULL AS TIMESTAMP), :series_checked,
           CAST(NULL AS INT), CAST(NULL AS INT), 'running', CAST(NULL AS STRING))
        """,
        args={"run_id": run_id, "series_checked": series_checked},
    )

#fix the status to finished once completed 
def finish_run(
    spark: SparkSession,
    catalog: str,
    run_id: str,
    status: str,
    series_updated: int | None = None,
    rows_written: int | None = None,
    error_message: str | None = None,
) -> None:
    spark.sql(
        f"""
        UPDATE {catalog}.ops.run_log
        SET finish_time    = current_timestamp(),
            run_status     = :status,
            series_updated = CAST(:series_updated AS INT),
            rows_written   = CAST(:rows_written AS INT),
            error_message  = CAST(:error_message AS STRING)
        WHERE run_id = :run_id
        """,
        args={
            "run_id": run_id,
            "status": status,
            "series_updated": series_updated,
            "rows_written": rows_written,
            "error_message": error_message,
        },
    )