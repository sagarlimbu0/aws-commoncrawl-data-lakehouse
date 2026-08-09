"""
ingest_common_crawl_to_raw.py

Airflow-ready ingestion job for the AWS Common Crawl pipeline.

Pipeline position
------------------
S3 (raw Common Crawl CSV extracts) --> [THIS SCRIPT] --> RAW.STG_AWS_CC_RAW (Postgres)
                                                              |
                                                              v
                                                   dbt: RAW -> STG -> INT -> MARTS -> analytics/metrics

What this script does (and nothing more)
-----------------------------------------
1. Reads partitioned CSV files with a fixed schema (produced upstream from Common Crawl indexes).
2. Applies light, non-lossy transformation only:
     - casts fetch_date to a proper timestamp
     - truncates a small number of free-text columns that occasionally contain
       oversized/base64 payloads (protects the raw table's VARCHAR limits)
     - stamps ingestion metadata (ingested_at, source_file, batch_id) for lineage
3. Appends the result to the RAW table via JDBC.
All real modeling (dedup, typing, business logic) happens in dbt, not here.

Credentials
-----------
No credentials are hardcoded. Postgres connection details are resolved at runtime
from an Airflow Connection (recommended) via PostgresHook, or (for local/CLI testing
outside Airflow) from environment variables. Swap in your org's secrets manager
(AWS Secrets Manager, Vault, etc.) by replacing `get_postgres_credentials()` below --
that is the single seam this script depends on.

Usage from Airflow
-------------------
    from airflow.operators.python import PythonOperator

    ingest = PythonOperator(
        task_id="ingest_common_crawl_raw",
        python_callable=run_ingestion,
        op_kwargs={
            "source_path": "s3a://my-bucket/common-crawl/repartitioned/{{ ds }}/",
            "postgres_conn_id": "aws_cc_raw_postgres",
            "table_name": '"raw"."stg_aws_cc_raw"',
            "batch_id": "{{ run_id }}",
        },
    )

CLI usage (local testing)
--------------------------
    export PG_HOST=localhost PG_PORT=5432 PG_DB=aws_common PG_USER=airflow PG_PASSWORD=airflow
    python ingest_common_crawl_to_raw.py --source-path data/repartition_data/ \
        --table-name '"raw"."stg_aws_cc_raw"' --batch-id manual_test_1
"""

from __future__ import annotations

import argparse
import logging
import sys
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingest_common_crawl_to_raw")

# --------------------------------------------------------------------------- #
# Schema (matches the upstream Common Crawl extract exactly; do not widen/
# narrow types here -- schema drift belongs in dbt source tests, not silently
# absorbed at ingest time)
# --------------------------------------------------------------------------- #
AWS_CRAWL_SCHEMA = StructType(
    [
        StructField("ingest_id", StringType(), False),
        StructField("crawl_id", StringType(), False),
        StructField("url", StringType(), False),
        StructField("url_surtkey", StringType(), True),
        StructField("url_host_registered_domain", StringType(), True),
        StructField("url_host_tld", StringType(), True),
        StructField("fetch_date", StringType(), True),  # cast to timestamp in transform()
        StructField("fetch_status", ShortType(), True),
        StructField("content_mime_detected", StringType(), True),
        StructField("content_languages", StringType(), True),
        StructField("content_charset", StringType(), True),
        StructField("warc_filename", StringType(), True),
        StructField("warc_record_offset", LongType(), True),
        StructField("warc_record_length", LongType(), True),
    ]
)

# Columns known to occasionally carry oversized values (e.g. base64-encoded
# preview images embedded in redirect/query metadata) that will otherwise blow
# past the raw table's VARCHAR(50000) column limit and abort the whole batch.
TRUNCATE_COLUMNS = {
    "url": 8000,
    "content_languages": 2000,
}
MAX_VARCHAR_LEN = 50000  # matches RAW.STG_AWS_CC_RAW column definition


# --------------------------------------------------------------------------- #
# Credentials (safer method: Airflow Connection via PostgresHook)
# --------------------------------------------------------------------------- #
def get_postgres_credentials(postgres_conn_id: str | None) -> Dict[str, str]:
    """
    Resolve Postgres connection details without hardcoding secrets.

    Preferred path: Airflow Connection (stored in the metastore / your secrets
    backend -- e.g. AWS Secrets Manager, HashiCorp Vault -- whichever
    `secrets_backend` your Airflow deployment is configured with).

    Fallback path: environment variables, useful for local/CLI runs outside
    Airflow. Never commit real values for these -- inject them via your
    orchestrator, not this file.
    """
    if postgres_conn_id:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = PostgresHook(postgres_conn_id=postgres_conn_id).get_connection(postgres_conn_id)
        return {
            "host": conn.host,
            "port": str(conn.port or 5432),
            "database": conn.schema,
            "user": conn.login,
            "password": conn.password,
        }

    import os

    required = ["PG_HOST", "PG_PORT", "PG_DB", "PG_USER", "PG_PASSWORD"]
    missing = [v for v in required if not os.environ.get(v)]
    if missing:
        raise RuntimeError(
            f"Missing env vars for local run: {missing}. "
            "Set them, or pass --postgres-conn-id to use an Airflow Connection instead."
        )
    return {
        "host": os.environ["PG_HOST"],
        "port": os.environ["PG_PORT"],
        "database": os.environ["PG_DB"],
        "user": os.environ["PG_USER"],
        "password": os.environ["PG_PASSWORD"],
    }


def build_jdbc_url_and_props(creds: Dict[str, str]) -> tuple[str, Dict[str, str]]:
    jdbc_url = f"jdbc:postgresql://{creds['host']}:{creds['port']}/{creds['database']}"
    conn_properties = {
        "user": creds["user"],
        "password": creds["password"],
        "driver": "org.postgresql.Driver",
    }
    return jdbc_url, conn_properties


# --------------------------------------------------------------------------- #
# Spark
# --------------------------------------------------------------------------- #
def build_spark_session(app_name: str = "aws_cc_raw_ingest") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        # postgresql-42.7.x on the classpath is assumed to be provisioned by the
        # Spark environment (spark.jars / spark.jars.packages at cluster level),
        # not hardcoded here, so this script stays portable across environments.
        .getOrCreate()
    )


# --------------------------------------------------------------------------- #
# Extract + light transform
# --------------------------------------------------------------------------- #
def read_source_csvs(spark: SparkSession, source_path: str) -> DataFrame:
    logger.info("Reading source CSVs from %s", source_path)
    df = (
        spark.read.format("csv")
        .schema(AWS_CRAWL_SCHEMA)
        .option("header", "false")
        .load(source_path)
    )
    return df


def transform(df: DataFrame, batch_id: str) -> DataFrame:
    """Light, reversible transformation only. No dedup/business logic here."""
    for col_name, max_len in TRUNCATE_COLUMNS.items():
        df = df.withColumn(col_name, F.substring(F.col(col_name), 1, max_len))

    df = (
        df.withColumn("fetch_date", F.to_timestamp("fetch_date", "yyyyMMddHHmmss"))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
        .withColumn("batch_id", F.lit(batch_id))
    )
    return df


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def write_to_raw(
    df: DataFrame,
    table_name: str,
    jdbc_url: str,
    conn_properties: Dict[str, str],
) -> None:
    logger.info("Writing to raw table %s", table_name)
    (
        df.write.format("jdbc")
        .mode("append")
        .option("url", jdbc_url)
        .option("dbtable", table_name)
        .option("batchsize", 5000)  # batch inserts instead of row-by-row
        .options(**conn_properties)
        .save()
    )


# --------------------------------------------------------------------------- #
# Orchestration entrypoint (this is what Airflow calls)
# --------------------------------------------------------------------------- #
def run_ingestion(
    source_path: str,
    table_name: str,
    batch_id: str,
    postgres_conn_id: str | None = None,
) -> None:
    spark = build_spark_session()
    try:
        creds = get_postgres_credentials(postgres_conn_id)
        jdbc_url, conn_properties = build_jdbc_url_and_props(creds)

        raw_df = read_source_csvs(spark, source_path)
        transformed_df = transform(raw_df, batch_id)

        row_count = transformed_df.count()
        logger.info("Rows to ingest: %s", row_count)
        if row_count == 0:
            logger.warning("No rows found at %s -- skipping write.", source_path)
            return

        write_to_raw(transformed_df, table_name, jdbc_url, conn_properties)
        logger.info("Ingestion complete: %s rows -> %s", row_count, table_name)

    except Exception:
        logger.exception("Ingestion failed for source_path=%s", source_path)
        raise  # re-raise so the Airflow task is marked failed and can retry/alert
    finally:
        spark.stop()


# --------------------------------------------------------------------------- #
# CLI entrypoint (spark-submit / local testing)
# --------------------------------------------------------------------------- #
def _parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-path", required=True, help="S3/local path to source CSVs")
    parser.add_argument("--table-name", required=True, help='e.g. "raw"."stg_aws_cc_raw"')
    parser.add_argument("--batch-id", required=True, help="Unique run/batch identifier")
    parser.add_argument(
        "--postgres-conn-id",
        default=None,
        help="Airflow Connection id. Omit to fall back to PG_* env vars for local runs.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args(sys.argv[1:])
    run_ingestion(
        source_path=args.source_path,
        table_name=args.table_name,
        batch_id=args.batch_id,
        postgres_conn_id=args.postgres_conn_id,
    )
