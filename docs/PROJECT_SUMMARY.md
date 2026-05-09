# Project Summary: Big Data-Driven Analysis of Diabetes Risk Factors

## Problem Statement

Diabetes is a global health crisis affecting over 500 million people worldwide. Identifying high-risk individuals early can prevent progression from pre-diabetes to full diabetes, but patient data is fragmented across clinical labs, population surveys, and lifestyle records. Traditional spreadsheet tools cannot efficiently process and cross-analyze datasets of this size and variety. This project builds a scalable big data pipeline to consolidate three sources of diabetes-related patient data and produce actionable insights for health researchers and clinicians.

## Research Questions

1. Which demographic groups (age, gender) have the highest diabetes risk?
2. How do clinical markers (HbA1c, BMI, cholesterol, urea) differ between Normal, Pre-diabetic, and Diabetic patients?
3. Do lifestyle factors (physical activity, diet score, stress level, sleep duration) show measurable differences across diagnosis groups?
4. What comorbidities (hypertension, heart disease, smoking) are most strongly associated with diabetes?
5. Can we predict future diabetes risk per age-gender group using ML?

## Datasets Used

### Dataset 1 - Clinical Laboratory Records
- **File**: `dataset_of_diabetes.csv`
- **Records**: 1,000 patient records with full blood panel results
- **Columns**: HbA1c, BMI, cholesterol (total/HDL/LDL/VLDL), triglycerides, urea, creatinine
- **Target**: CLASS (N=Normal, P=Pre-diabetic, Y=Diabetic)
- **Distribution**: 103 Normal, 53 Pre-diabetic, 844 Diabetic
- **Contribution**: Clinical marker comparison across diagnosis groups

### Dataset 2 - Population Survey
- **File**: `diabetes_prediction_dataset.csv`
- **Records**: 100,000 patient records - primary dataset for ML and trend analysis
- **Columns**: age, gender, BMI, HbA1c, blood glucose, hypertension, heart disease, smoking history
- **Target**: diabetes (0=No, 1=Yes)
- **Distribution**: 91,500 Non-Diabetic (91.5%), 8,500 Diabetic (8.5%)
- **Contribution**: Demographic risk profiling, ML model, smoking analysis

### Dataset 3 - Lifestyle Factors
- **File**: `diabetes_synthetic_dataset.csv`
- **Records**: 1,000 synthetic patient records focused on lifestyle
- **Columns**: physical activity, daily steps, dietary score, stress level, sleep duration, family history, occupation
- **Target**: Diagnosis (Diabetic / Non-Diabetic / Pre-Diabetic)
- **Distribution**: 212 Diabetic, 410 Pre-Diabetic, 378 Non-Diabetic
- **Contribution**: Lifestyle and behavioral factor analysis

## Pipeline Architecture

```
Raw CSVs (3 files in data_lake/raw/)
       |
       v
[01_data_ingestion.py] -- exploration and null checks
       |
       v
[02_kafka_simulator.py] -- streaming simulation
       |
       v
[03_etl_spark.py] -- PySpark cleaning + 5 transformations
       |
       v
[data_lake/processed/] -- 8 Parquet files
       |
       +---> [06_postgres_load.py] --> PostgreSQL (8 tables)
       |
       +---> [07_mongo_insert.py] --> MongoDB (1 collection)
       |
       v
[04_ml_model.py] -- Logistic Regression predictions
       |
       v
[08_sql_queries.py] -- 7 SQL analytical queries
[09_nosql_queries.py] -- 6 MongoDB queries
       |
       v
[10_export_to_looker.py] -- 8 CSVs for Looker Studio
       |
       v
[Looker Studio Dashboard] -- 4-page interactive visualization
```

## Key Findings (Expected Based on Analysis Design)

- Diabetic patients in the clinical dataset are expected to show significantly higher average HbA1c (8-12%) compared to Normal patients (~5.0-5.5%), a clinically meaningful difference
- Obese patients (BMI >= 30) are expected to show the highest diabetic percentage across all BMI categories in the survey dataset
- Patients aged 60 and above are expected to show higher diabetic risk than younger age groups, particularly among males
- Current smokers are expected to show higher HbA1c and diabetic rates compared to never-smokers and former smokers
- Patients with both hypertension and heart disease are expected to show the highest diabetic percentage in comorbidity analysis
- Diabetic patients in the lifestyle dataset are expected to show lower daily steps, lower dietary scores, higher stress levels, and shorter sleep duration compared to Non-Diabetic patients

## ML Model Summary

- **Algorithm**: Logistic Regression (PySpark MLlib)
- **Training data**: 80,000 rows from the 100,000-record survey dataset
- **Test data**: 20,000 rows
- **Features used**: age, BMI, HbA1c level, blood glucose level, hypertension status, heart disease status
- **Evaluation**: AUC-ROC (primary) and Accuracy
- **Output**: Predicted diabetic percentage per age group and gender, saved as `ml_predictions.csv` and stored in PostgreSQL

## Dashboard Overview (4 Looker Studio Pages)

### Page 1 - Overview
- **Audience**: Anyone wanting a quick national-level picture
- **Shows**: Total patients, overall diabetic %, average HbA1c, average BMI as KPI cards; pie chart of diagnosis distribution; bar chart of diabetic % by age group

### Page 2 - Risk Factors
- **Audience**: Public health researchers identifying at-risk groups
- **Shows**: Diabetic % by BMI category; diabetic % by smoking history; grouped bar of diabetic % by age group + gender; scatter of avg HbA1c vs avg BMI

### Page 3 - Clinical and Lifestyle Markers
- **Audience**: Clinicians and health educators
- **Shows**: Clinical marker comparison (HbA1c, BMI, cholesterol, urea) across Normal/Pre-diabetic/Diabetic patients; lifestyle factor comparison (activity, steps, dietary score, stress, sleep) across diagnosis groups

### Page 4 - ML Predictions
- **Audience**: Health planners for resource allocation
- **Shows**: Heatmap of predicted diabetic % by age group and gender; comparison of actual vs predicted diabetic rates; table of exact predicted values per group

## Technologies Used

| Technology | Purpose |
|------------|---------|
| Apache Spark 3.5 / PySpark | Distributed data processing and ML |
| PostgreSQL | Structured storage and SQL analytical queries |
| MongoDB | Document storage for patient risk profile summaries |
| Python 3.13 | Scripting and pipeline orchestration |
| pandas | Parquet loading and export |
| python-dotenv | Environment variable management |
| Looker Studio | Interactive dashboard visualization |
| queue + threading | Kafka streaming simulation |

## Limitations

- Dataset 1 and 3 are small (~1,000 rows each); findings from these may not be statistically robust
- Dataset 2 is class-imbalanced (8.5% positive rate); the model may under-predict diabetic cases without resampling
- Dataset 3 is synthetic and may not reflect real-world patterns
- Logistic Regression assumes linear decision boundaries; a more complex model (Random Forest, XGBoost) may perform better
- The three datasets come from different sources and cannot be row-level merged; analysis is done per dataset separately

## Logging Implementation

All scripts implement detailed logging with Python's `logging` module:

```
2026-05-08 10:30:45 | 03_ETL_SPARK | INFO | STARTED | Cleaning Clinical Dataset
2026-05-08 10:30:46 | 03_ETL_SPARK | INFO | RESULT | Raw count: 1000
2026-05-08 10:30:47 | 03_ETL_SPARK | INFO | SUCCESS | Cleaned count: 998
2026-05-08 10:30:47 | 03_ETL_SPARK | INFO | RESULT | Rows removed: 2
```

Each log entry includes:
- **Timestamp**: Date and time of the event
- **Process Name**: Script or function name
- **Level**: INFO, WARNING, ERROR
- **Status**: STARTED, SUCCESS, FAILED, WARNING, RESULT
- **Message**: Detailed description or output
