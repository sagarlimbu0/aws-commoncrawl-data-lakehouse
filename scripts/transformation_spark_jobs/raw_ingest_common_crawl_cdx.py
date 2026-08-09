"""
raw_ingest_common_crawl_cdx.py

Airflow-ready PySpark job: raw/bronze ingestion of Common Crawl CDXJ index
files (source: https://commoncrawl.org/cdxj-index).

WHAT THIS DOES (and, importantly, what it doesn't)
----------------------------------------------------
This is a light "landing" job for an ELT pipeline. Its only jobs are to:
  1. Read the raw CDXJ index lines reliably (no data loss, no corruption).
  2. Attach light, non-destructive structure + audit/lineage metadata.
  3. Land the result as Parquet, partitioned by ingestion date.

It deliberately does NOT parse the JSON payload, split URLs, cast types,
dedupe, or apply any business logic. That belongs in dbt staging/
intermediate/mart models downstream, where it's testable, versioned, and
easy to evolve without re-running Spark. Keeping this layer "dumb" is what
makes the raw table trustworthy for audits and safe to reprocess from.

SOURCE FORMAT (confirmed against Common Crawl's own docs)
-----------------------------------------------------------
Each line in a CDXJ index file looks like:

    <urlkey> <timestamp> {"url": "...", "mime": "...", "status": "200", ...}

    e.g.
    ca,derivative)/audio_file_out_chop 20210124184737 {"url": "https://wiki.derivative.ca/...", "mime": "text/html", "status": "200", "digest": "...", "length": "13050", "offset": "628841038", "filename": "crawl-data/...warc.gz", "charset": "UTF-8", "languages": "eng"}

This is NOT CSV. `urlkey` and `timestamp` are the only two fields
guaranteed to exist and be comma-free; everything else lives inside a JSON
object whose schema Common Crawl can (and does) extend over time. Reading
this with a comma-delimited CSV parser (as an earlier exploratory version
of this job did) silently corrupts any record whose JSON contains a comma,
and `header=True` on a headerless file drops the first real record of
every input file. This job avoids both problems by reading lines as plain
text and splitting only on the first two spaces.

OUTPUT SCHEMA (raw / bronze table)
------------------------------------
  raw_line          string  - the untouched original line (full audit trail)
  urlkey            string  - SURT-form key, split off the front of the line
  capture_timestamp string  - capture timestamp, split off the line
  raw_json_payload  string  - the untouched remainder of the line (a JSON
                               string) - parse this in dbt, not here
  source_file       string  - originating input file (lineage)
  dag_run_id        string  - Airflow run id, if provided (lineage)
  ingestion_ts      timestamp - when this job processed the record
  ingestion_date    date      - partition column

CONFIGURATION (environment variables; all optional, sensible local defaults)
------------------------------------------------------------------------------
  RAW_INPUT_PATH     Directory/file/glob of source .gz (or plain) CDXJ
                      files. Spark auto-decompresses .gz by extension and
                      accepts directories or glob patterns natively.
                      Default: "data"
  RAW_OUTPUT_PATH     Output directory for the raw Parquet table.
                      Default: "data_sources/raw/common_crawl_cdx"
  OUTPUT_FORMAT       Output file format. Default: "parquet"
  WRITE_MODE          Spark write mode. Default: "overwrite"
                       (combined with dynamic partition overwrite, see
                       below, so reruns only replace the partition(s) just
                       processed - safe for Airflow retries/backfills)
  PARTITION_COLUMN    Column to partition output by. Default: "ingestion_date"
  NUM_PARTITIONS      Output partition count for repartition(). Default: 8
  SPARK_APP_NAME      Spark application name. Default: "common_crawl_raw_ingest"
  SPARK_MASTER        Spark master URL. Default: "local[*]" (dev/testing)
  DAG_RUN_ID           Airflow run id, for lineage. Default: "manual"

USAGE
-----
  Local/dev:
      RAW_INPUT_PATH=data RAW_OUTPUT_PATH=data_sources/raw/common_crawl_cdx \\
          python raw_ingest_common_crawl_cdx.py

  Airflow (BashOperator example):
      BashOperator(
          task_id="ingest_common_crawl_raw",
          bash_command="python /opt/airflow/dags/scripts/raw_ingest_common_crawl_cdx.py",
          env={
              "RAW_INPUT_PATH": "{{ var.value.cc_raw_input_path }}",
              "RAW_OUTPUT_PATH": "{{ var.value.cc_raw_output_path }}",
              "DAG_RUN_ID": "{{ run_id }}",
          },
      )

  Airflow (SparkSubmitOperator example):
      SparkSubmitOperator(
          task_id="ingest_common_crawl_raw",
          application="/opt/airflow/dags/scripts/raw_ingest_common_crawl_cdx.py",
          env_vars={
              "RAW_INPUT_PATH": "{{ var.value.cc_raw_input_path }}",
              "RAW_OUTPUT_PATH": "{{ var.value.cc_raw_output_path }}",
              "DAG_RUN_ID": "{{ run_id }}",
          },
      )
"""

from __future__ import annotations

import logging
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("raw_ingest_common_crawl_cdx")


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #
class Config:
    """All job configuration, sourced from environment variables so Airflow
    can inject per-run values without editing this file."""

    def __init__(self) -> None:
        self.input_path: str = os.environ.get("RAW_INPUT_PATH", "data")
        self.output_path: str = os.environ.get(
            "RAW_OUTPUT_PATH", "data_sources/raw/common_crawl_cdx"
        )
        self.output_format: str = os.environ.get("OUTPUT_FORMAT", "parquet")
        self.write_mode: str = os.environ.get("WRITE_MODE", "overwrite")
        self.partition_column: str = os.environ.get(
            "PARTITION_COLUMN", "ingestion_date"
        )
        self.num_partitions: int = int(os.environ.get("NUM_PARTITIONS", "8"))
        self.app_name: str = os.environ.get(
            "SPARK_APP_NAME", "common_crawl_raw_ingest"
        )
        self.spark_master: str = os.environ.get("SPARK_MASTER", "local[*]")
        self.dag_run_id: str = os.environ.get("DAG_RUN_ID", "manual")

    def __repr__(self) -> str:
        return (
            f"Config(input_path={self.input_path!r}, "
            f"output_path={self.output_path!r}, "
            f"output_format={self.output_format!r}, "
            f"write_mode={self.write_mode!r}, "
            f"partition_column={self.partition_column!r}, "
            f"num_partitions={self.num_partitions}, "
            f"app_name={self.app_name!r}, "
            f"spark_master={self.spark_master!r}, "
            f"dag_run_id={self.dag_run_id!r})"
        )


# --------------------------------------------------------------------------- #
# Spark session
# --------------------------------------------------------------------------- #
def get_spark_session(cfg: Config) -> SparkSession:
    spark = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        # Rerunning a task (Airflow retry/backfill) should only replace the
        # partition(s) just written, not the whole table.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------- #
# Read
# --------------------------------------------------------------------------- #
def read_raw_lines(spark: SparkSession, input_path: str) -> DataFrame:
    """Read CDXJ index files as plain text, one row per line.

    Using `text()` instead of `csv()` is the key fix versus the original
    exploratory notebook: it makes no delimiter assumptions, never mistakes
    a data row for a header, and can't corrupt rows whose JSON payload
    happens to contain a comma. Spark transparently handles .gz
    decompression and accepts a directory, file, or glob pattern.
    """
    logger.info("Reading raw CDXJ lines from: %s", input_path)
    df = spark.read.text(input_path).withColumnRenamed("value", "raw_line")
    return df


# --------------------------------------------------------------------------- #
# Light transform (structural only - no business logic)
# --------------------------------------------------------------------------- #
def apply_light_structure(df: DataFrame, dag_run_id: str) -> DataFrame:
    """Split off the two fixed fields (`urlkey`, `timestamp`) and leave the
    rest of the line untouched as `raw_json_payload`. Adds audit/lineage
    columns. Does not parse JSON, cast types, or drop any data.
    """
    # limit=3 preserves spaces inside the JSON payload itself.
    parts = F.split(F.col("raw_line"), " ", 3)

    df_struct = (
        df.withColumn("urlkey", parts.getItem(0))
        .withColumn("capture_timestamp", parts.getItem(1))
        .withColumn("raw_json_payload", parts.getItem(2))
        .withColumn("source_file", F.input_file_name())
        .withColumn("dag_run_id", F.lit(dag_run_id))
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("ingestion_date", F.current_date())
    )
    return df_struct


def log_audit_metrics(df: DataFrame) -> None:
    """Cheap data-quality signal for monitoring: how many lines didn't
    parse into the expected 3 parts. Doesn't fail the job - just logs, so
    the raw layer stays a faithful landing zone even for malformed input.
    """
    total = df.count()
    malformed = df.filter(
        F.col("urlkey").isNull()
        | F.col("capture_timestamp").isNull()
        | F.col("raw_json_payload").isNull()
    ).count()
    logger.info("Rows read: %d | Rows missing urlkey/timestamp/json: %d", total, malformed)
    if total and malformed / total > 0.01:
        logger.warning(
            "More than 1%% of rows failed to split into urlkey/timestamp/json "
            "(%d/%d). Source format may have changed - raw_line is preserved "
            "for investigation.",
            malformed,
            total,
        )


# --------------------------------------------------------------------------- #
# Write
# --------------------------------------------------------------------------- #
def write_raw_table(df: DataFrame, cfg: Config) -> None:
    logger.info(
        "Writing raw table to %s (format=%s, mode=%s, partitioned by %s, %d partitions)",
        cfg.output_path,
        cfg.output_format,
        cfg.write_mode,
        cfg.partition_column,
        cfg.num_partitions,
    )
    (
        df.repartition(cfg.num_partitions)
        .write.mode(cfg.write_mode)
        .partitionBy(cfg.partition_column)
        .format(cfg.output_format)
        .save(cfg.output_path)
    )


# --------------------------------------------------------------------------- #
# Orchestration
# --------------------------------------------------------------------------- #
def run(cfg: Config) -> None:
    logger.info("Starting job with config: %s", cfg)
    spark = get_spark_session(cfg)
    try:
        raw = read_raw_lines(spark, cfg.input_path)
        structured = apply_light_structure(raw, cfg.dag_run_id)
        log_audit_metrics(structured)
        write_raw_table(structured, cfg)
        logger.info("Job completed successfully.")
    finally:
        spark.stop()


def main() -> None:
    cfg = Config()
    try:
        run(cfg)
    except Exception:
        logger.exception("Job failed.")
        sys.exit(1)


if __name__ == "__main__":
    main()
