#!/usr/bin/env python3
"""
================================================================================
03_ETL_SPARK.PY
================================================================================
PySpark ETL - cleans all 3 datasets and builds 5 analytical transformation tables.

Process: etl_spark
Status: Transforms raw data into cleaned Parquet files with aggregations

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time
from pyspark.sql.functions import col, trim, when, upper, lit, count, avg, round as spark_round, sum as spark_sum
# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    SPARK_CONFIG,
    RAW_DIR,
    PROCESSED_DIR,
    DATASET_CLINICAL,
    DATASET_SURVEY,
    DATASET_LIFESTYLE,
    setup_logger
)

# Initialize logger
logger = setup_logger("03_ETL_SPARK")


def create_spark_session():
    """
    Create and configure SparkSession.
    
    Returns:
        Configured SparkSession
    """
    logger.info("STARTED | Creating SparkSession")
    
    from pyspark.sql import SparkSession
    
    builder = SparkSession.builder.appName(SPARK_CONFIG["appName"])
    
    for key, value in SPARK_CONFIG.items():
        if key != "appName":
            builder = builder.config(key, value)
    
    spark = builder.getOrCreate()
    
    # Reduce Spark logging verbosity
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info(f"SUCCESS | SparkSession created: {SPARK_CONFIG['appName']}")
    return spark


def clean_clinical_dataset(spark, filepath: str):
    """
    Clean the clinical dataset (dataset_of_diabetes.csv).
    
    Args:
        spark: SparkSession
        filepath: Path to CSV file
    
    Returns:
        Cleaned DataFrame
    """
    
    logger.info("=" * 70)
    logger.info("STARTED | Cleaning Clinical Dataset")
    logger.info("=" * 70)
    
    # Read CSV
    df = spark.read.csv(filepath, header=True, inferSchema=True)
    raw_count = df.count()
    logger.info(f"RESULT | Raw count: {raw_count}")
    
    # Clean: drop null/empty CLASS, standardize
    df_cleaned = df.filter(
        col("CLASS").isNotNull() & 
        (trim(col("CLASS")) != "")
    )
    
    # Filter valid CLASS values
    df_cleaned = df_cleaned.filter(
        trim(col("CLASS")).isin(["N", "P", "Y"])
    )
    
    # Drop null/invalid BMI and AGE
    df_cleaned = df_cleaned.filter(
        col("BMI").isNotNull() & 
        col("AGE").isNotNull() &
        (col("BMI") > 0) &
        (col("AGE") > 0)
    )
    
    # Drop duplicates
    df_cleaned = df_cleaned.dropDuplicates()
    
    # Map CLASS to full labels
    df_cleaned = df_cleaned.withColumn(
        "diagnosis",
        when(trim(col("CLASS")) == "N", "Normal")
        .when(trim(col("CLASS")) == "P", "Pre-diabetic")
        .when(trim(col("CLASS")) == "Y", "Diabetic")
        .otherwise("Unknown")
    )
    
    # Standardize Gender
    df_cleaned = df_cleaned.withColumn(
        "gender",
        upper(trim(col("Gender")))
    )
    
    # Select and rename columns
    df_final = df_cleaned.select(
        col("AGE").alias("age"),
        col("gender"),
        col("BMI").alias("bmi"),
        col("HbA1c").alias("hba1c"),
        col("Urea").alias("urea"),
        col("Cr").alias("creatinine"),
        col("Chol").alias("cholesterol"),
        col("TG").alias("triglycerides"),
        col("HDL").alias("hdl"),
        col("LDL").alias("ldl"),
        col("VLDL").alias("vldl"),
        col("diagnosis"),
        lit("clinical").alias("source")
    )
    
    cleaned_count = df_final.count()
    removed = raw_count - cleaned_count
    
    logger.info(f"SUCCESS | Cleaned count: {cleaned_count}")
    logger.info(f"RESULT | Rows removed: {removed}")
    
    return df_final


def clean_survey_dataset(spark, filepath: str):
    """
    Clean the survey dataset (diabetes_prediction_dataset.csv).
    
    Args:
        spark: SparkSession
        filepath: Path to CSV file
    
    Returns:
        Cleaned DataFrame
    """
    from pyspark.sql.functions import col, trim, when, lit
    
    logger.info("=" * 70)
    logger.info("STARTED | Cleaning Survey Dataset")
    logger.info("=" * 70)
    
    # Read CSV
    df = spark.read.csv(filepath, header=True, inferSchema=True)
    raw_count = df.count()
    logger.info(f"RESULT | Raw count: {raw_count}")
    
    # Drop null diabetes
    df_cleaned = df.filter(col("diabetes").isNotNull())
    
    # Drop null/invalid BMI and age
    df_cleaned = df_cleaned.filter(
        col("bmi").isNotNull() & 
        col("age").isNotNull() &
        (col("bmi") > 0) &
        (col("age") > 0)
    )
    
    # Filter out gender='Other'
    df_cleaned = df_cleaned.filter(
        trim(col("gender")) != "Other"
    )
    
    # Drop duplicates
    df_cleaned = df_cleaned.dropDuplicates()
    
    # Map 0/1 to diagnosis labels
    df_cleaned = df_cleaned.withColumn(
        "diagnosis",
        when(col("diabetes") == 0, "Non-Diabetic")
        .when(col("diabetes") == 1, "Diabetic")
        .otherwise("Unknown")
    )
    
    # Standardize gender
    df_cleaned = df_cleaned.withColumn(
        "gender",
        when(col("gender") == "Female", "F")
        .when(col("gender") == "Male", "M")
        .otherwise(col("gender"))
    )
    
    # Select and rename columns
    df_final = df_cleaned.select(
        col("age"),
        col("gender"),
        col("bmi"),
        col("HbA1c_level").alias("hba1c"),
        col("blood_glucose_level"),
        col("hypertension"),
        col("heart_disease"),
        col("smoking_history"),
        col("diagnosis"),
        lit("survey").alias("source")
    )
    
    cleaned_count = df_final.count()
    removed = raw_count - cleaned_count
    
    logger.info(f"SUCCESS | Cleaned count: {cleaned_count}")
    logger.info(f"RESULT | Rows removed: {removed}")
    
    return df_final


def clean_lifestyle_dataset(spark, filepath: str):
    """
    Clean the lifestyle dataset (diabetes_synthetic_dataset.csv).
    
    Args:
        spark: SparkSession
        filepath: Path to CSV file
    
    Returns:
        Cleaned DataFrame
    """
    from pyspark.sql.functions import col, when, lit
    
    logger.info("=" * 70)
    logger.info("STARTED | Cleaning Lifestyle Dataset")
    logger.info("=" * 70)
    
    # Read CSV
    df = spark.read.csv(filepath, header=True, inferSchema=True)
    raw_count = df.count()
    logger.info(f"RESULT | Raw count: {raw_count}")
    
    # Drop null Diagnosis
    df_cleaned = df.filter(col("Diagnosis").isNotNull())
    
    # Drop null/invalid BMI and Age
    df_cleaned = df_cleaned.filter(
        col("BMI").isNotNull() & 
        col("Age").isNotNull() &
        (col("BMI") > 0) &
        (col("Age") > 0)
    )
    
    # Drop duplicates
    df_cleaned = df_cleaned.dropDuplicates()
    
    # Standardize gender
    df_cleaned = df_cleaned.withColumn(
        "gender",
        when(col("Gender") == "Female", "F")
        .when(col("Gender") == "Male", "M")
        .otherwise(col("Gender"))
    )
    
    # Select and rename columns
    df_final = df_cleaned.select(
        col("Age").alias("age"),
        col("gender"),
        col("BMI").alias("bmi"),
        col("HbA1c").alias("hba1c"),
        col("Glucose_Level").alias("blood_glucose_level"),
        col("Physical_Activity_Min").alias("physical_activity_min"),
        col("Daily_Steps").alias("daily_steps"),
        col("Dietary_Score").alias("dietary_score"),
        col("Stress_Level").alias("stress_level"),
        col("Sleep_Duration").alias("sleep_duration"),
        col("Family_History").alias("family_history"),
        col("Smoking_Status").alias("smoking_history"),
        col("Diagnosis").alias("diagnosis"),
        col("Occupation").alias("occupation"),
        lit("lifestyle").alias("source")
    )
    
    cleaned_count = df_final.count()
    removed = raw_count - cleaned_count
    
    logger.info(f"SUCCESS | Cleaned count: {cleaned_count}")
    logger.info(f"RESULT | Rows removed: {removed}")
    
    return df_final


def create_age_risk_profile(df_survey):
    """
    Transformation 1: Age risk profile from survey dataset.
    
    Args:
        df_survey: Cleaned survey DataFrame
    
    Returns:
        Age risk profile DataFrame
    """
    from pyspark.sql.functions import col, when, count, sum as spark_sum, avg, round as spark_round
    
    logger.info("-" * 50)
    logger.info("STARTED | Creating Age Risk Profile")
    
    # Add age_group column
    df = df_survey.withColumn(
        "age_group",
        when(col("age") < 30, "Under 30")
        .when((col("age") >= 30) & (col("age") < 45), "30-44")
        .when((col("age") >= 45) & (col("age") < 60), "45-59")
        .otherwise("60 and above")
    )
    
    # Group by age_group and gender
    df_profile = df.groupBy("age_group", "gender").agg(
        count("*").alias("total_patients"),
        spark_sum(when(col("diagnosis") == "Diabetic", 1).otherwise(0)).alias("diabetic_count"),
        spark_round(avg("hba1c"), 2).alias("avg_hba1c"),
        spark_round(avg("bmi"), 2).alias("avg_bmi"),
        spark_round(avg("blood_glucose_level"), 2).alias("avg_glucose")
    )
    
    # Calculate diabetic percentage
    df_profile = df_profile.withColumn(
        "diabetic_pct",
        spark_round((col("diabetic_count") / col("total_patients")) * 100, 2)
    )
    
    row_count = df_profile.count()
    logger.info(f"SUCCESS | Age Risk Profile created: {row_count} rows")
    
    # Show sample
    logger.info("RESULT | Sample rows:")
    for row in df_profile.take(10):
        logger.info(f"  {row}")
    
    return df_profile


def create_bmi_risk_table(df_survey):
    """
    Transformation 2: BMI risk table from survey dataset.
    
    Args:
        df_survey: Cleaned survey DataFrame
    
    Returns:
        BMI risk table DataFrame
    """
    from pyspark.sql.functions import col, when, count, sum as spark_sum, avg, round as spark_round
    
    logger.info("-" * 50)
    logger.info("STARTED | Creating BMI Risk Table")
    
    # Add BMI category
    df = df_survey.withColumn(
        "bmi_category",
        when(col("bmi") < 18.5, "Underweight")
        .when((col("bmi") >= 18.5) & (col("bmi") < 25), "Normal")
        .when((col("bmi") >= 25) & (col("bmi") < 30), "Overweight")
        .otherwise("Obese")
    )
    
    # Group by BMI category
    df_bmi = df.groupBy("bmi_category").agg(
        count("*").alias("total_patients"),
        spark_sum(when(col("diagnosis") == "Diabetic", 1).otherwise(0)).alias("diabetic_count"),
        spark_round(avg("hba1c"), 2).alias("avg_hba1c"),
        spark_round(avg("blood_glucose_level"), 2).alias("avg_glucose")
    )
    
    # Calculate diabetic percentage
    df_bmi = df_bmi.withColumn(
        "diabetic_pct",
        spark_round((col("diabetic_count") / col("total_patients")) * 100, 2)
    )
    
    row_count = df_bmi.count()
    logger.info(f"SUCCESS | BMI Risk Table created: {row_count} rows")
    
    # Show all rows
    logger.info("RESULT | All rows:")
    for row in df_bmi.collect():
        logger.info(f"  {row}")
    
    return df_bmi


def create_smoking_risk_table(df_survey):
    """
    Transformation 3: Smoking risk table from survey dataset.
    
    Args:
        df_survey: Cleaned survey DataFrame
    
    Returns:
        Smoking risk table DataFrame
    """
    from pyspark.sql.functions import col, count, sum as spark_sum, avg, round as spark_round, when
    
    logger.info("-" * 50)
    logger.info("STARTED | Creating Smoking Risk Table")
    
    # Filter out 'No Info'
    df = df_survey.filter(col("smoking_history") != "No Info")
    
    # Group by smoking_history
    df_smoking = df.groupBy("smoking_history").agg(
        count("*").alias("total_patients"),
        spark_sum(when(col("diagnosis") == "Diabetic", 1).otherwise(0)).alias("diabetic_count"),
        spark_round(avg("hba1c"), 2).alias("avg_hba1c")
    )
    
    # Calculate diabetic percentage
    df_smoking = df_smoking.withColumn(
        "diabetic_pct",
        spark_round((col("diabetic_count") / col("total_patients")) * 100, 2)
    )
    
    row_count = df_smoking.count()
    logger.info(f"SUCCESS | Smoking Risk Table created: {row_count} rows")
    
    # Show all rows
    logger.info("RESULT | All rows:")
    for row in df_smoking.collect():
        logger.info(f"  {row}")
    
    return df_smoking


def create_clinical_markers_table(df_clinical):
    """
    Transformation 4: Clinical markers by diagnosis.
    
    Args:
        df_clinical: Cleaned clinical DataFrame
    
    Returns:
        Clinical markers table DataFrame
    """
    from pyspark.sql.functions import col, count, avg, round as spark_round
    
    logger.info("-" * 50)
    logger.info("STARTED | Creating Clinical Markers Table")
    
    # Group by diagnosis
    df_markers = df_clinical.groupBy("diagnosis").agg(
        count("*").alias("total_patients"),
        spark_round(avg("hba1c"), 2).alias("avg_hba1c"),
        spark_round(avg("bmi"), 2).alias("avg_bmi"),
        spark_round(avg("urea"), 2).alias("avg_urea"),
        spark_round(avg("cholesterol"), 2).alias("avg_chol"),
        spark_round(avg("triglycerides"), 2).alias("avg_tg"),
        spark_round(avg("hdl"), 2).alias("avg_hdl"),
        spark_round(avg("ldl"), 2).alias("avg_ldl")
    )
    
    row_count = df_markers.count()
    logger.info(f"SUCCESS | Clinical Markers Table created: {row_count} rows")
    
    # Show all rows
    logger.info("RESULT | All rows:")
    for row in df_markers.collect():
        logger.info(f"  {row}")
    
    return df_markers


def create_lifestyle_summary_table(df_lifestyle):
    """
    Transformation 5: Lifestyle summary by diagnosis.
    
    Args:
        df_lifestyle: Cleaned lifestyle DataFrame
    
    Returns:
        Lifestyle summary table DataFrame
    """
    from pyspark.sql.functions import col, count, avg, round as spark_round
    
    logger.info("-" * 50)
    logger.info("STARTED | Creating Lifestyle Summary Table")
    
    # Group by diagnosis
    df_summary = df_lifestyle.groupBy("diagnosis").agg(
        count("*").alias("total_patients"),
        spark_round(avg("bmi"), 2).alias("avg_bmi"),
        spark_round(avg("hba1c"), 2).alias("avg_hba1c"),
        spark_round(avg("physical_activity_min"), 2).alias("avg_activity_min"),
        spark_round(avg("daily_steps"), 2).alias("avg_daily_steps"),
        spark_round(avg("dietary_score"), 2).alias("avg_dietary_score"),
        spark_round(avg("stress_level"), 2).alias("avg_stress"),
        spark_round(avg("sleep_duration"), 2).alias("avg_sleep")
    )
    
    row_count = df_summary.count()
    logger.info(f"SUCCESS | Lifestyle Summary Table created: {row_count} rows")
    
    # Show all rows
    logger.info("RESULT | All rows:")
    for row in df_summary.collect():
        logger.info(f"  {row}")
    
    return df_summary


def save_to_parquet(df, name: str, path: str) -> None:
    """
    Save DataFrame to Parquet format.
    
    Args:
        df: DataFrame to save
        name: Table name for logging
        path: Output directory path
    """
    output_path = os.path.join(path, name)
    logger.info(f"STARTED | Saving {name} to Parquet")
    
    df.write.mode("overwrite").parquet(output_path)
    
    logger.info(f"SUCCESS | Saved {name} to {output_path}")


def main():
    """Main ETL workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | ETL Pipeline with PySpark")
    logger.info("=" * 70)
    
    start_time = time.time()
    
    # Create SparkSession
    spark = create_spark_session()
    
    try:
        # =====================================================================
        # PART A: CLEAN EACH DATASET
        # =====================================================================
        
        # Clinical dataset
        clinical_path = os.path.join(RAW_DIR, DATASET_CLINICAL)
        df_clinical = clean_clinical_dataset(spark, clinical_path)
        
        # Survey dataset
        survey_path = os.path.join(RAW_DIR, DATASET_SURVEY)
        df_survey = clean_survey_dataset(spark, survey_path)
        
        # Lifestyle dataset
        lifestyle_path = os.path.join(RAW_DIR, DATASET_LIFESTYLE)
        df_lifestyle = clean_lifestyle_dataset(spark, lifestyle_path)
        
        # =====================================================================
        # PART B: TRANSFORMATIONS
        # =====================================================================
        
        logger.info("=" * 70)
        logger.info("STARTED | Creating Analytical Transformations")
        logger.info("=" * 70)
        
        # Transformation 1: Age Risk Profile
        df_age_risk = create_age_risk_profile(df_survey)
        
        # Transformation 2: BMI Risk Table
        df_bmi_risk = create_bmi_risk_table(df_survey)
        
        # Transformation 3: Smoking Risk Table
        df_smoking_risk = create_smoking_risk_table(df_survey)
        
        # Transformation 4: Clinical Markers Table
        df_clinical_markers = create_clinical_markers_table(df_clinical)
        
        # Transformation 5: Lifestyle Summary Table
        df_lifestyle_summary = create_lifestyle_summary_table(df_lifestyle)
        
        # =====================================================================
        # SAVE ALL TABLES TO PARQUET
        # =====================================================================
        
        logger.info("=" * 70)
        logger.info("STARTED | Saving Tables to Parquet")
        logger.info("=" * 70)
        
        # Cleaned datasets
        save_to_parquet(df_clinical, "clinical_data", PROCESSED_DIR)
        save_to_parquet(df_survey, "survey_data", PROCESSED_DIR)
        save_to_parquet(df_lifestyle, "lifestyle_data", PROCESSED_DIR)
        
        # Transformation tables
        save_to_parquet(df_age_risk, "age_risk_profile", PROCESSED_DIR)
        save_to_parquet(df_bmi_risk, "bmi_risk_table", PROCESSED_DIR)
        save_to_parquet(df_smoking_risk, "smoking_risk_table", PROCESSED_DIR)
        save_to_parquet(df_clinical_markers, "clinical_markers_table", PROCESSED_DIR)
        save_to_parquet(df_lifestyle_summary, "lifestyle_summary_table", PROCESSED_DIR)
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | ETL Pipeline Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Files saved to: {PROCESSED_DIR}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | ETL Pipeline error: {e}")
        raise
        
    finally:
        # Stop SparkSession
        spark.stop()
        logger.info("SUCCESS | SparkSession stopped")


if __name__ == "__main__":
    sys.exit(main())
