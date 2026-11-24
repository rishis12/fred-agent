"adding raw data into bonze database"
import json
from datetime import datetime, timezone

from pyspark.sql.types import StringType, StructField, StructType, TimestampType
#hard setting the data type and nullability for each field in each of the bronze tables, written in pyspark 
RAW_OBSERVATIONS_SCHEMA = StructType([
    StructField("series_id", StringType(), False),
    StructField("payload", StringType(), True),
    StructField("request_params", StringType(), True),
    StructField("pulled_at", TimestampType(), False),
    StructField("run_id", StringType(), False),
])

RAW_METADATA_SCHEMA = StructType([
    StructField("series_id", StringType(), False),
    StructField("payload", StringType(), True),
    StructField("pulled_at", TimestampType(), False),
    StructField("run_id", StringType(), False),
])


def utc_now():
    return datetime.now(timezone.utc)


# take Fred data and turn it into rows for the observation table from json 

def build_observation_rows(series_id, pages, run_id, pulled_at):
    return [
        (series_id, raw_text, json.dumps(params, sort_keys=True), pulled_at, run_id)
        for raw_text, params in pages
    ]

# take Fred data and turn it into rows for the metadata table from json 
def build_metadata_rows(series_id, raw_text, run_id, pulled_at):
    return [(series_id, raw_text, pulled_at, run_id)]


# Spark code to append to delta tables on databricks

def _append(spark, table, rows, schema):
    if not rows:
        return 0
    df = spark.createDataFrame(rows, schema=schema)
    df.write.mode("append").saveAsTable(table)
    return len(rows)

#uses python from above to write to delta tables 
def write_raw_observations(spark, catalog, series_id, pages, run_id, pulled_at):
    rows = build_observation_rows(series_id, pages, run_id, pulled_at)
    return _append(spark, f"{catalog}.bronze.raw_observations", rows, RAW_OBSERVATIONS_SCHEMA)

#uses python from above to write to delta tables 
def write_raw_metadata(spark, catalog, series_id, raw_text, run_id, pulled_at):
    rows = build_metadata_rows(series_id, raw_text, run_id, pulled_at)
    return _append(spark, f"{catalog}.bronze.raw_series_metadata", rows, RAW_METADATA_SCHEMA)




# #testing code
# import uuid

# run_id = str(uuid.uuid4())
# for sid in ["PAYEMS", "GDPC1", "RSAFS", "PCEPI", "DGS10"]:
#     pulled_at = utc_now()

#     meta_text, _ = client.get_series_metadata(sid)
#     write_raw_metadata(spark, "fred", sid, meta_text, run_id, pulled_at)

#     pages = client.get_observations(sid)
#     n = write_raw_observations(spark, "fred", sid, pages, run_id, pulled_at)
#     print(sid, "pages written:", n)
#check db
# SELECT series_id, run_id, pulled_at, length(payload) AS payload_chars
# FROM fred.bronze.raw_observations;