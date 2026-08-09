### Architecture of the Data pipeline and Web-Scale Analytics Platform using AWS Common Crawl + PySpark
- This is a ongoing project to build a data pipeline that ingests data from the source (AWS Open Data Common Crawl corpus) and stores into data warehouse for advanced analytics

### Problem Statement:
Common Crawl open data contains **petabytes** of web archive data. This project demonstrates how to build a scalable lakehouse pipeline for ingestion, transformation, and analytics.

### Data Source:
- [Common Crawl](https://commoncrawl.org/) - A massive corpus of web crawl data freely available on AWS
- More information from the diagram and concept can provide detail understanding of the project. This project structure will evolve over time as different factors are required to be conisidered.

### Key Highlights
* Distributed ETL with PySpark on AWS
* Large-scale web data cleaning & transformation
* Spark SQL–based warehousing (Parquet / Delta / Redshift)
* Data quality validation & schema enforcement
* ML-ready datasets for segmentation, trend analysis, and predictive modeling
* Scalable architecture for deep learning & AI applications

#### Project Architecture
![Project Concept](https://github.com/sagarlimbu0/AWS-Common-Crawl-Data-Pipeline-Analytics-with-PysSpark-SQL/blob/main/docs/project_concept.jpg)

### Project Template
```
├── .github/
│   ├── workflows/
│   │   ├── download_aws_data.yml
├── airflow/
├── data/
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
├── scripts/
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
