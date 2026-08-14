### Web-Scale Analytics Platform using AWS Common Crawl + PySpark
- This is a ongoing project to build a data pipeline that ingests data from the source (AWS Open Data Common Crawl corpus) and produces reliable, analytics-and ML-ready datasets.

### Problem Statement:
Common Crawl provides a massive, continuously growing corpus of web crawl data that is impractical to process efficiently on a single machine.

This project explores how to design a scalable data platform capable of:

- Ingesting large-volume web crawl data
- Performing distributed transformation with PySpark
- Managing raw and processed data using object storage and columnar formats
- Enforcing data quality and schema contracts
- Producing curated datasets for analytics and ML

### Data Source:
- [Common Crawl](https://commoncrawl.org/) - A massive corpus of web crawl data freely available on AWS
- More information from the diagram and concept can provide detail understanding of the project. This project structure will evolve over time as different factors are required to be conisidered.

#### Project status: 
This is an ongoing project. The architecture and implementation will evolve as scalability, reliability, performance, and analytical requirements are evaluated.

### Key Highlights
* Distributed ETL with PySpark
* Large-scale web data cleaning & transformation
* Spark SQL–based warehousing (Parquet)
* Data quality validation & schema enforcement
* ML-ready datasets for segmentation, trend analysis, and predictive modeling

#### Project Architecture
![Project Concept](https://github.com/sagarlimbu0/AWS-Common-Crawl-Data-Pipeline-Analytics-with-PysSpark-SQL/blob/main/docs/project_concept.jpg)

### Data Flow

```
       Common Crawl
     (S3 / Data Lake)                ← massive raw open data source
            ↓
        Py + Bash                    ← fetch/filter common crawl segments by index
       (Ingestion)                   
            ↓
          Spark                      ← distributed processing, cast, dedup (docker container)
     (Transformation)  
            ↓
     Parquet / Iceberg               ← massive processed data (Local)
        (Storage)
            ↓
        Postgres                     ← curated / smaller analytical datasets (docker container)
            ↓
           dbt                       ← staging -> intermediate -> marts (tests/lineage)
      (data modeling)
            ↓
    Analytics / ML metrics
    (dashboards + feature datasets)

```

### Project Structure
```
├── .github/
│   ├── workflows/
│   │   ├── download_aws_data.yml
├── airflow/
├── docs/
├── examples/
    ├── notebooks/
├── logs
├── data_pipeline/
    ├── 01_ingestion_py_sh
    ├── 02_transformation_spark_jobs/
    ├── data_modeling_dbt/
├── tests/
├── .gitignore
├── docker-compose.yaml                    # Local stack: Airflow, Postgres, spark-notebook
├── Dockerfile
├── instructions.txt                       # Quick-start notes
├── LICENSE
├── README.md
└── requirements.txt
```

## Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.9+
- Apache Spark
- dbt (`dbt-core` + `dbt-postgres` or `dbt-snowflake`)

### Local Setup

```bash
# 1. Clone the repo
git clone https://github.com/sagarlimbu0/aws-commoncrawl-data-lakehouse.git
cd aws-commoncrawl-data-lakehouse

# 2. Start services (Airflow, Postgres)
docker compose up -d

# 3. Install Python dependencies
pip install -r requirements.txt

# 4. (Ingestion): Fetch Common Crawl CDX index data
bash data_pipeline/01_ingestion_py_sh/01_fetch_aws_crawl_data_specific_year.sh

# 5. (Transformation): Run PySpark ingestion job (Bronze → Silver → Postgres RAW table)
#
#  Pre-checks:
#    - data/repartition_data/ must exist — produced by step 4 (ingestion scripts)
#    - Spark runtime: running locally requires `spark-submit --version` on PATH;
#      running inside Docker uses the spark-notebook container defined in docker-compose.yaml
#
#  Required configs (mapped into the spark-notebook container via docker-compose.yaml):
#    - JDBC JAR:   ./configs/spark_notebook_configs  →  /home/jovyan/jars
#    - Work dir:   ./data_pipeline/02_transformation_spark_jobs  →  /home/jovyan/work

export PG_HOST=localhost PG_PORT=5432 PG_DB=aws_common PG_USER=airflow PG_PASSWORD=airflow

python data_pipeline/02_transformation_spark_jobs/ingest_common_crawl_to_raw.py \
    --source-path data/repartition_data/ \
    --table-name '"raw"."stg_aws_cc_raw"' \
    --batch-id manual_test_1

# Result: appends rows to raw.stg_aws_cc_raw with batch_id + ingested_at lineage stamps.

# 6. (Data Modeling): Run dbt models (RAW → Staging → Intermediate → Marts)
#    Requires ~/.dbt/profiles.yml — see Prerequisites above.
cd data_pipeline/03_data_modeling_dbt/common_crawl_data_modeling
dbt debug        # verify connection before running
dbt run
dbt test
```