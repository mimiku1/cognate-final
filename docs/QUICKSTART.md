# Quick Start

Get the Diabetes Big Data Analytics pipeline running in 5 steps.

## Prerequisites Checklist

Before starting, ensure you have:
- [ ] Java JDK 11 with `JAVA_HOME` set
- [ ] Apache Spark 3.5 with `SPARK_HOME` set
- [ ] winutils.exe in `C:\hadoop\bin` with `HADOOP_HOME` set (Windows only)
- [ ] PostgreSQL running with `diabetes_db` database created
- [ ] MongoDB running on `localhost:27017`
- [ ] Python 3.13 installed

## Step 1 - Install Dependencies

```bash
cd diabetes-bigdata
pip install -r requirements.txt
```

## Step 2 - Configure Credentials

```bash
# Copy the example environment file
copy .env.example .env

# Edit .env and update DB_PASSWORD if different from "postgres"
```

## Step 3 - Place Dataset CSV Files

Place these three files in `data_lake/raw/`:
- `dataset_of_diabetes.csv`
- `diabetes_prediction_dataset.csv`
- `diabetes_synthetic_dataset.csv`

## Step 4 - Create PostgreSQL Tables

1. Open pgAdmin 4
2. Connect to `diabetes_db`
3. Open Query Tool (Tools -> Query Tool)
4. Paste contents of `storage/05_postgres_setup.sql`
5. Run (F5)

## Step 5 - Run the Pipeline

```bash
# First, test connections
python 00_test_connections.py

# Then run the full pipeline
python pipeline/11_run_pipeline.py
```

## Expected Runtime

- Full pipeline: 3 to 5 minutes
- ETL (PySpark): longest step, ~2 minutes
- Output files: `data_lake/output/`

## Common Errors and Fixes

### 1. "JAVA_HOME not set"
Set `JAVA_HOME` in System Environment Variables pointing to your JDK installation.

### 2. "winutils.exe not found"
- Place `winutils.exe` in `C:\hadoop\bin`
- Set `HADOOP_HOME=C:\hadoop`

### 3. "could not connect to server" (psycopg2)
- Make sure PostgreSQL is running
- Check that `.env` password matches your postgres user

### 4. "Connection refused" (MongoDB)
- Start MongoDB service via `services.msc`
- Or run: `net start MongoDB`

### 5. "Parquet file not found"
- Run `03_etl_spark.py` before `06_postgres_load.py`
- Or use `pipeline/11_run_pipeline.py` which handles order automatically

### 6. Import errors
- Ensure all dependencies are installed: `pip install -r requirements.txt`
- Check Python version: `python --version` (should be 3.13+)

## Verifying Success

After the pipeline completes, check:

1. **Parquet files** in `data_lake/processed/`:
   - `clinical_data/`
   - `survey_data/`
   - `lifestyle_data/`
   - `age_risk_profile/`
   - `bmi_risk_table/`
   - `smoking_risk_table/`
   - `clinical_markers_table/`
   - `lifestyle_summary_table/`

2. **CSV files** in `data_lake/output/`:
   - All transformation tables as CSVs
   - `ml_predictions.csv`
   - `dashboard_summary.csv`

3. **PostgreSQL tables** in pgAdmin:
   - 8 tables with data

4. **MongoDB collection**:
   - `patient_risk_profiles` with documents

## Next Steps

1. Upload CSVs from `data_lake/output/` to Google Sheets
2. Connect Google Sheets to Looker Studio
3. Build the 4-page dashboard as described in `PROJECT_SUMMARY.md`
