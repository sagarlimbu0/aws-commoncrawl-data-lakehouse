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
* Distributed ETL with PySpark on AWS
* Large-scale web data cleaning & transformation
* Spark SQL–based warehousing (Parquet / Delta / Redshift)
* Data quality validation & schema enforcement
* ML-ready datasets for segmentation, trend analysis, and predictive modeling
* Scalable architecture for deep learning & AI applications

#### Project Architecture
![Project Concept](https://github.com/sagarlimbu0/AWS-Common-Crawl-Data-Pipeline-Analytics-with-PysSpark-SQL/blob/main/docs/project_concept.jpg)

### Data Flow

```
    Common Crawl
        ↓
    S3 / Data Lake                 ← massive raw data
        ↓
    Spark                          ← distributed processing
        ↓
    Parquet / Iceberg              ← massive processed data
        ↓
    Postgres                       ← curated / smaller analytical datasets
        ↓
    dbt                            ← modeling
        ↓
    Analytics / ML metrics
```

### Project Template
```
├── .github/
│   ├── workflows/
│   │   ├── download_aws_data.yml
├── airflow/
├── docs/
    ├── Data_Model_Docs/
    ├── 01_Project Structure.docx
    ├── 02_example_spark_jobs.docx
    ├── CommonCrawl_SQL_Interview_Questions.pdf
    ├── project_architecture.jpg
    ├── project_concept.drawio
    ├── project_concept.jpg
├── examples/
    ├── notebooks/
├── logs
├── data_pipeline/
    ├── data_modeling_dbt
    ├── ingestion_py_sh
        ├── download_aws_crawl_data/
    ├── transformation_spark_jobs
├── tests/
├── .gitignore
├── docker-compose.yaml
├── Dockerfile
├── instructions.txt
├── LICENSE
├── README.md
├── requirements.txt
```
