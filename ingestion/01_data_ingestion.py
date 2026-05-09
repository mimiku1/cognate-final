#!/usr/bin/env python3
"""
================================================================================
01_DATA_INGESTION.PY
================================================================================
Data ingestion and exploration for all three diabetes datasets.

Process: data_ingestion
Status: Loads, explores, and validates all CSV datasets

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
from config.settings import (
    RAW_DIR,
    DATASET_CLINICAL,
    DATASET_SURVEY,
    DATASET_LIFESTYLE,
    setup_logger
)

# Initialize logger
logger = setup_logger("01_DATA_INGESTION")


def explore_dataset(filepath: str, name: str) -> pd.DataFrame:
    """
    Load and explore a dataset with detailed logging.
    
    Args:
        filepath: Full path to the CSV file
        name: Display name for the dataset
    
    Returns:
        Loaded DataFrame
    """
    logger.info("=" * 70)
    logger.info(f"STARTED | Loading dataset: {name}")
    logger.info("=" * 70)
    
    try:
        # Load the dataset
        df = pd.read_csv(filepath)
        
        logger.info(f"SUCCESS | Dataset loaded: {name}")
        logger.info(f"RESULT | Shape: {df.shape[0]} rows x {df.shape[1]} columns")
        logger.info(f"RESULT | Columns: {list(df.columns)}")
        
        # Display first 5 rows
        logger.info("-" * 50)
        logger.info("RESULT | First 5 rows:")
        for idx, row in df.head().iterrows():
            logger.info(f"  Row {idx}: {dict(row)}")
        
        # Null count analysis
        logger.info("-" * 50)
        logger.info("RESULT | Null count per column:")
        null_counts = df.isnull().sum().sort_values(ascending=False)
        for col, count in null_counts.items():
            if count > 0:
                logger.info(f"  {col}: {count} nulls")
        
        if null_counts.sum() == 0:
            logger.info("  No null values found in dataset")
        
        # Data types
        logger.info("-" * 50)
        logger.info("RESULT | Data types:")
        for col, dtype in df.dtypes.items():
            logger.info(f"  {col}: {dtype}")
        
        logger.info(f"SUCCESS | Exploration complete for: {name}")
        return df
        
    except FileNotFoundError:
        logger.error(f"FAILED | File not found: {filepath}")
        raise
    except Exception as e:
        logger.error(f"FAILED | Error loading {name}: {e}")
        raise


def analyze_clinical_dataset(df: pd.DataFrame) -> None:
    """
    Analyze unique values in clinical dataset.
    
    Args:
        df: Clinical dataset DataFrame
    """
    logger.info("-" * 50)
    logger.info("STARTED | Analyzing clinical dataset unique values")
    
    # Gender analysis
    logger.info(f"RESULT | Unique Gender values: {df['Gender'].unique().tolist()}")
    logger.info(f"RESULT | Gender distribution:")
    for gender, count in df['Gender'].value_counts().items():
        logger.info(f"  {gender}: {count}")
    
    # CLASS analysis
    logger.info(f"RESULT | Unique CLASS values: {df['CLASS'].unique().tolist()}")
    logger.info(f"RESULT | CLASS distribution:")
    for cls, count in df['CLASS'].value_counts().items():
        logger.info(f"  {cls}: {count}")
    
    logger.info("SUCCESS | Clinical dataset analysis complete")


def analyze_survey_dataset(df: pd.DataFrame) -> None:
    """
    Analyze unique values in survey dataset.
    
    Args:
        df: Survey dataset DataFrame
    """
    logger.info("-" * 50)
    logger.info("STARTED | Analyzing survey dataset unique values")
    
    # Gender analysis
    logger.info(f"RESULT | Unique gender values: {df['gender'].unique().tolist()}")
    logger.info(f"RESULT | Gender distribution:")
    for gender, count in df['gender'].value_counts().items():
        logger.info(f"  {gender}: {count}")
    
    # Smoking history analysis
    logger.info(f"RESULT | Unique smoking_history values: {df['smoking_history'].unique().tolist()}")
    logger.info(f"RESULT | Smoking history distribution:")
    for smoking, count in df['smoking_history'].value_counts().items():
        logger.info(f"  {smoking}: {count}")
    
    # Diabetes analysis
    logger.info(f"RESULT | Unique diabetes values: {df['diabetes'].unique().tolist()}")
    logger.info(f"RESULT | Diabetes distribution:")
    for status, count in df['diabetes'].value_counts().items():
        logger.info(f"  {status}: {count}")
    
    logger.info("SUCCESS | Survey dataset analysis complete")


def analyze_lifestyle_dataset(df: pd.DataFrame) -> None:
    """
    Analyze unique values in lifestyle dataset.
    
    Args:
        df: Lifestyle dataset DataFrame
    """
    logger.info("-" * 50)
    logger.info("STARTED | Analyzing lifestyle dataset unique values")
    
    # Gender analysis
    logger.info(f"RESULT | Unique Gender values: {df['Gender'].unique().tolist()}")
    logger.info(f"RESULT | Gender distribution:")
    for gender, count in df['Gender'].value_counts().items():
        logger.info(f"  {gender}: {count}")
    
    # Smoking status analysis
    logger.info(f"RESULT | Unique Smoking_Status values: {df['Smoking_Status'].unique().tolist()}")
    logger.info(f"RESULT | Smoking status distribution:")
    for status, count in df['Smoking_Status'].value_counts().items():
        logger.info(f"  {status}: {count}")
    
    # Diagnosis analysis
    logger.info(f"RESULT | Unique Diagnosis values: {df['Diagnosis'].unique().tolist()}")
    logger.info(f"RESULT | Diagnosis distribution:")
    for diagnosis, count in df['Diagnosis'].value_counts().items():
        logger.info(f"  {diagnosis}: {count}")
    
    # Occupation analysis
    logger.info(f"RESULT | Unique Occupation values: {df['Occupation'].unique().tolist()}")
    logger.info(f"RESULT | Occupation distribution:")
    for occupation, count in df['Occupation'].value_counts().items():
        logger.info(f"  {occupation}: {count}")
    
    logger.info("SUCCESS | Lifestyle dataset analysis complete")


def simulate_streaming(df: pd.DataFrame, num_rows: int = 20) -> None:
    """
    Simulate streaming data ingestion.
    
    Args:
        df: Survey dataset DataFrame
        num_rows: Number of rows to stream
    """
    logger.info("=" * 70)
    logger.info("STARTED | Simulating streaming data ingestion")
    logger.info("=" * 70)
    
    for idx in range(min(num_rows, len(df))):
        row = df.iloc[idx]
        message = (
            f"Record {idx + 1}: "
            f"age={row['age']}, "
            f"gender={row['gender']}, "
            f"HbA1c={row['HbA1c_level']}, "
            f"glucose={row['blood_glucose_level']}, "
            f"diabetes={row['diabetes']}"
        )
        logger.info(f"STREAM | {message}")
        time.sleep(0.05)
    
    logger.info(f"SUCCESS | Streamed {num_rows} records")


def main():
    """Main ingestion workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | Data Ingestion Pipeline")
    logger.info("=" * 70)
    
    start_time = time.time()
    
    # =========================================================================
    # DATASET 1: CLINICAL
    # =========================================================================
    clinical_path = os.path.join(RAW_DIR, DATASET_CLINICAL)
    df_clinical = explore_dataset(clinical_path, "Clinical Dataset (dataset_of_diabetes.csv)")
    analyze_clinical_dataset(df_clinical)
    
    # =========================================================================
    # DATASET 2: SURVEY
    # =========================================================================
    survey_path = os.path.join(RAW_DIR, DATASET_SURVEY)
    df_survey = explore_dataset(survey_path, "Survey Dataset (diabetes_prediction_dataset.csv)")
    analyze_survey_dataset(df_survey)
    
    # =========================================================================
    # DATASET 3: LIFESTYLE
    # =========================================================================
    lifestyle_path = os.path.join(RAW_DIR, DATASET_LIFESTYLE)
    df_lifestyle = explore_dataset(lifestyle_path, "Lifestyle Dataset (diabetes_synthetic_dataset.csv)")
    analyze_lifestyle_dataset(df_lifestyle)
    
    # =========================================================================
    # STREAMING SIMULATION
    # =========================================================================
    simulate_streaming(df_survey, num_rows=20)
    
    # =========================================================================
    # SUMMARY
    # =========================================================================
    elapsed = time.time() - start_time
    
    logger.info("=" * 70)
    logger.info("SUCCESS | Data Ingestion Complete")
    logger.info("=" * 70)
    logger.info(f"RESULT | Clinical dataset: {len(df_clinical)} rows")
    logger.info(f"RESULT | Survey dataset: {len(df_survey)} rows")
    logger.info(f"RESULT | Lifestyle dataset: {len(df_lifestyle)} rows")
    logger.info(f"RESULT | Total rows ingested: {len(df_clinical) + len(df_survey) + len(df_lifestyle)}")
    logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
    logger.info("=" * 70)
    
    return 0


if __name__ == "__main__":
    sys.exit(main())
