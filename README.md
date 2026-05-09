# Diabetes Risk Factor Big Data Analytics

A complete big data pipeline that consolidates three sources of diabetes patient data - clinical lab records (1,000 rows), a population health survey (100,000 rows), and a lifestyle factors dataset (1,000 rows) - processes them using Apache PySpark, stores insights in PostgreSQL and MongoDB, and visualizes findings through a 4-page Looker Studio dashboard with ML predictions through a Logistic Regression model.

**Python 3.13 Compatible** - All code, libraries, and dependencies are fully compatible with Python 3.13.

## Tech Stack

- **Processing**: PySpark 3.5 (Apache Spark)
- **Structured DB**: PostgreSQL via psycopg2
- **NoSQL DB**: MongoDB via pymongo
- **ML**: PySpark MLlib LogisticRegression
- **Pipeline**: Python subprocess automation
- **Streaming Simulation**: Python queue + threading (Kafka pattern)
- **Config Management**: python-dotenv
- **Visualization**: Looker Studio via Google Sheets

## Project Structure

```
diabetes-bigdata/
├── config/
│   ├── __init__.py
│   └── settings.py              # Centralized config (paths, DB, Spark)
├── data_lake/
│   ├── raw/                     # CSV files placed here manually
│   │   ├── dataset_of_diabetes.csv
│   │   ├── diabetes_prediction_dataset.csv
│   │   └── diabetes_synthetic_dataset.csv
│   ├── processed/               # PySpark Parquet output
│   └── output/                  # Final CSVs for Looker Studio
├── ingestion/
│   ├── __init__.py
│   ├── 01_data_ingestion.py     # Data loading and exploration
│   └── 02_kafka_simulator.py    # Streaming simulation
├── processing/
│   ├── __init__.py
│   ├── 03_etl_spark.py          # PySpark ETL transformations
│   └── 04_ml_model.py           # Logistic Regression model
├── storage/
│   ├── __init__.py
│   ├── 05_postgres_setup.sql    # PostgreSQL table creation
│   ├── 06_postgres_load.py      # Load data to PostgreSQL
│   └── 07_mongo_insert.py       # Insert to MongoDB
├── queries/
│   ├── __init__.py
│   ├── 08_sql_queries.py        # 7 analytical SQL queries
│   └── 09_nosql_queries.py      # 6 MongoDB queries
├── pipeline/
│   ├── __init__.py
│   ├── 11_run_pipeline.py       # Pipeline orchestration
│   └── pipeline_log.txt         # Execution log
├── dashboard/
│   ├── __init__.py
│   └── 10_export_to_looker.py   # CSV export for dashboards
├── docs/
│   ├── QUICKSTART.md            # Get running in 5 steps
│   ├── SETUP_GUIDE.md           # Full environment setup
│   └── PROJECT_SUMMARY.md       # Problem, findings, architecture
├── 00_test_connections.py       # Verify setup before running
├── .env                         # Environment variables (not in git)
├── .env.example                 # Template for .env
├── .gitignore
├── requirements.txt
└── README.md
```

## Quick Start

See [docs/QUICKSTART.md](docs/QUICKSTART.md) for running the project in 5 steps.
See [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md) for full Windows environment setup.

## Datasets Required

Place these three files in `data_lake/raw/` before running:
- `dataset_of_diabetes.csv` (1,000 clinical lab records)
- `diabetes_prediction_dataset.csv` (100,000 survey records)
- `diabetes_synthetic_dataset.csv` (1,000 lifestyle records)

## Run Order

### Step 0 (Manual)
1. Place CSVs in `data_lake/raw/`
2. Run `storage/05_postgres_setup.sql` in pgAdmin

### Step 1: Test Connections
```bash
python 00_test_connections.py
```

### Step 2: Run Full Pipeline
```bash
python pipeline/11_run_pipeline.py
```

### OR Run Individual Scripts
```bash
python ingestion/01_data_ingestion.py
python ingestion/02_kafka_simulator.py
python processing/03_etl_spark.py
python storage/06_postgres_load.py
python storage/07_mongo_insert.py
python processing/04_ml_model.py
python queries/08_sql_queries.py
python queries/09_nosql_queries.py
python dashboard/10_export_to_looker.py
```

## Output Files

After full pipeline run, these files are created in `data_lake/output/`:
- `age_risk_profile.csv`
- `bmi_risk_table.csv`
- `smoking_risk_table.csv`
- `clinical_markers_table.csv`
- `lifestyle_summary_table.csv`
- `survey_data_sample.csv`
- `clinical_data.csv`
- `lifestyle_data.csv`
- `ml_predictions.csv`
- `dashboard_summary.csv`
- `sql_query_results.csv`
- `kafka_stream_output.csv`

## Dashboard (Looker Studio)

4 pages:
1. **Overview**: KPI cards + prevalence charts
2. **Risk Factors**: BMI, smoking, age/gender breakdown
3. **Clinical and Lifestyle**: marker comparison by diagnosis
4. **ML Predictions**: actual vs predicted heatmap

Upload CSVs from `data_lake/output/` to Google Sheets, then connect each sheet as a data source in Looker Studio.

## Logging

All scripts implement detailed logging with:
- Date and time timestamps
- Current process/function name
- Execution status (STARTED, SUCCESS, FAILED, WARNING)
- Relevant outputs/results
- Error messages and exceptions

Log format:
```
2026-05-08 10:30:45 | 01_DATA_INGESTION | INFO | STARTED | Loading dataset: Clinical Dataset
2026-05-08 10:30:46 | 01_DATA_INGESTION | INFO | SUCCESS | Dataset loaded: 1000 rows x 14 columns
```

## Documentation

- [docs/QUICKSTART.md](docs/QUICKSTART.md) - Run in 5 steps
- [docs/SETUP_GUIDE.md](docs/SETUP_GUIDE.md) - Full Windows environment setup
- [docs/PROJECT_SUMMARY.md](docs/PROJECT_SUMMARY.md) - Problem, findings, architecture
