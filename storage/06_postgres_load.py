#!/usr/bin/env python3
"""
================================================================================
06_POSTGRES_LOAD.PY
================================================================================
Load Parquet files into PostgreSQL tables.

Process: postgres_load
Status: Batch inserts data from processed Parquet files to PostgreSQL

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time
from typing import List, Dict, Any

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import psycopg2
from psycopg2.extras import execute_batch

from config.settings import (
    POSTGRES_CONFIG,
    PROCESSED_DIR,
    setup_logger
)

# Initialize logger
logger = setup_logger("06_POSTGRES_LOAD")

# Batch size for inserts
BATCH_SIZE = 500


def get_connection():
    """
    Create PostgreSQL database connection.
    
    Returns:
        Database connection
    """
    logger.info("STARTED | Connecting to PostgreSQL")
    
    try:
        connection = psycopg2.connect(**POSTGRES_CONFIG)
        logger.info("SUCCESS | Connected to PostgreSQL")
        return connection
    except Exception as e:
        logger.error(f"FAILED | Connection error: {e}")
        raise


def load_parquet(table_name: str) -> pd.DataFrame:
    """
    Load Parquet file for a table.
    
    Args:
        table_name: Name of the table/parquet folder
    
    Returns:
        DataFrame with the data
    """
    parquet_path = os.path.join(PROCESSED_DIR, table_name)
    logger.info(f"STARTED | Loading Parquet: {parquet_path}")
    
    try:
        df = pd.read_parquet(parquet_path)
        logger.info(f"SUCCESS | Loaded {len(df)} rows from {table_name}")
        return df
    except Exception as e:
        logger.error(f"FAILED | Error loading {table_name}: {e}")
        raise


def insert_clinical_data(connection, df: pd.DataFrame) -> int:
    """
    Insert clinical data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with clinical data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting clinical_data")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO clinical_data 
        (age, gender, bmi, hba1c, urea, creatinine, cholesterol, 
         triglycerides, hdl, ldl, vldl, diagnosis, source)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            int(row['age']),
            row['gender'],
            float(row['bmi']),
            float(row['hba1c']),
            float(row['urea']) if pd.notna(row.get('urea')) else None,
            float(row['creatinine']) if pd.notna(row.get('creatinine')) else None,
            float(row['cholesterol']) if pd.notna(row.get('cholesterol')) else None,
            float(row['triglycerides']) if pd.notna(row.get('triglycerides')) else None,
            float(row['hdl']) if pd.notna(row.get('hdl')) else None,
            float(row['ldl']) if pd.notna(row.get('ldl')) else None,
            float(row['vldl']) if pd.notna(row.get('vldl')) else None,
            row['diagnosis'],
            row['source']
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into clinical_data")
    return len(rows)


def insert_survey_data(connection, df: pd.DataFrame) -> int:
    """
    Insert survey data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with survey data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting survey_data")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO survey_data 
        (age, gender, bmi, hba1c, blood_glucose_level, hypertension, 
         heart_disease, smoking_history, diagnosis, source)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            float(row['age']),
            row['gender'],
            float(row['bmi']),
            float(row['hba1c']),
            int(row['blood_glucose_level']),
            int(row['hypertension']),
            int(row['heart_disease']),
            row['smoking_history'],
            row['diagnosis'],
            row['source']
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into survey_data")
    return len(rows)


def insert_lifestyle_data(connection, df: pd.DataFrame) -> int:
    """
    Insert lifestyle data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with lifestyle data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting lifestyle_data")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO lifestyle_data 
        (age, gender, bmi, hba1c, blood_glucose_level, physical_activity_min,
         daily_steps, dietary_score, stress_level, sleep_duration,
         family_history, smoking_history, diagnosis, occupation, source)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            int(row['age']),
            row['gender'],
            float(row['bmi']),
            float(row['hba1c']),
            int(row['blood_glucose_level']),
            int(row['physical_activity_min']),
            int(row['daily_steps']),
            int(row['dietary_score']),
            int(row['stress_level']),
            float(row['sleep_duration']),
            row['family_history'],
            row['smoking_history'],
            row['diagnosis'],
            row['occupation'],
            row['source']
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into lifestyle_data")
    return len(rows)


def insert_age_risk_profile(connection, df: pd.DataFrame) -> int:
    """
    Insert age risk profile data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with age risk profile data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting age_risk_profile")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO age_risk_profile 
        (age_group, gender, total_patients, diabetic_count, diabetic_pct,
         avg_hba1c, avg_bmi, avg_glucose)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            row['age_group'],
            row['gender'],
            int(row['total_patients']),
            int(row['diabetic_count']),
            float(row['diabetic_pct']),
            float(row['avg_hba1c']),
            float(row['avg_bmi']),
            float(row['avg_glucose'])
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into age_risk_profile")
    return len(rows)


def insert_bmi_risk_table(connection, df: pd.DataFrame) -> int:
    """
    Insert BMI risk table data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with BMI risk data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting bmi_risk_table")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO bmi_risk_table 
        (bmi_category, total_patients, diabetic_count, diabetic_pct,
         avg_hba1c, avg_glucose)
        VALUES (%s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            row['bmi_category'],
            int(row['total_patients']),
            int(row['diabetic_count']),
            float(row['diabetic_pct']),
            float(row['avg_hba1c']),
            float(row['avg_glucose'])
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into bmi_risk_table")
    return len(rows)


def insert_smoking_risk_table(connection, df: pd.DataFrame) -> int:
    """
    Insert smoking risk table data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with smoking risk data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting smoking_risk_table")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO smoking_risk_table 
        (smoking_history, total_patients, diabetic_count, diabetic_pct, avg_hba1c)
        VALUES (%s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            row['smoking_history'],
            int(row['total_patients']),
            int(row['diabetic_count']),
            float(row['diabetic_pct']),
            float(row['avg_hba1c'])
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into smoking_risk_table")
    return len(rows)


def insert_clinical_markers_table(connection, df: pd.DataFrame) -> int:
    """
    Insert clinical markers table data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with clinical markers data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting clinical_markers_table")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO clinical_markers_table 
        (diagnosis, total_patients, avg_hba1c, avg_bmi, avg_urea,
         avg_chol, avg_tg, avg_hdl, avg_ldl)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            row['diagnosis'],
            int(row['total_patients']),
            float(row['avg_hba1c']),
            float(row['avg_bmi']),
            float(row['avg_urea']),
            float(row['avg_chol']),
            float(row['avg_tg']),
            float(row['avg_hdl']),
            float(row['avg_ldl'])
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into clinical_markers_table")
    return len(rows)


def insert_lifestyle_summary_table(connection, df: pd.DataFrame) -> int:
    """
    Insert lifestyle summary table data into PostgreSQL.
    
    Args:
        connection: Database connection
        df: DataFrame with lifestyle summary data
    
    Returns:
        Number of rows inserted
    """
    logger.info("STARTED | Inserting lifestyle_summary_table")
    
    cursor = connection.cursor()
    
    insert_query = """
        INSERT INTO lifestyle_summary_table 
        (diagnosis, total_patients, avg_bmi, avg_hba1c, avg_activity_min,
         avg_daily_steps, avg_dietary_score, avg_stress, avg_sleep)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    
    rows = []
    for _, row in df.iterrows():
        rows.append((
            row['diagnosis'],
            int(row['total_patients']),
            float(row['avg_bmi']),
            float(row['avg_hba1c']),
            float(row['avg_activity_min']),
            float(row['avg_daily_steps']),
            float(row['avg_dietary_score']),
            float(row['avg_stress']),
            float(row['avg_sleep'])
        ))
    
    execute_batch(cursor, insert_query, rows, page_size=BATCH_SIZE)
    connection.commit()
    cursor.close()
    
    logger.info(f"SUCCESS | Inserted {len(rows)} rows into lifestyle_summary_table")
    return len(rows)


def clear_all_tables(connection) -> None:
    """
    Clear all data from tables before inserting.
    
    Args:
        connection: Database connection
    """
    logger.info("STARTED | Clearing existing data from tables")
    
    tables = [
        'clinical_data', 'survey_data', 'lifestyle_data',
        'age_risk_profile', 'bmi_risk_table', 'smoking_risk_table',
        'clinical_markers_table', 'lifestyle_summary_table'
    ]
    
    cursor = connection.cursor()
    
    for table in tables:
        try:
            cursor.execute(f"DELETE FROM {table}")
            logger.info(f"SUCCESS | Cleared table: {table}")
        except Exception as e:
            logger.warning(f"WARNING | Could not clear {table}: {e}")
    
    connection.commit()
    cursor.close()
    
    logger.info("SUCCESS | All tables cleared")


def main():
    """Main data loading workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | PostgreSQL Data Loading")
    logger.info("=" * 70)
    
    start_time = time.time()
    total_rows = 0
    
    try:
        # Connect to database
        connection = get_connection()
        
        # Clear existing data
        clear_all_tables(connection)
        
        # =====================================================================
        # LOAD AND INSERT CLINICAL DATA
        # =====================================================================
        df_clinical = load_parquet("clinical_data")
        total_rows += insert_clinical_data(connection, df_clinical)
        
        # =====================================================================
        # LOAD AND INSERT SURVEY DATA
        # =====================================================================
        df_survey = load_parquet("survey_data")
        total_rows += insert_survey_data(connection, df_survey)
        
        # =====================================================================
        # LOAD AND INSERT LIFESTYLE DATA
        # =====================================================================
        df_lifestyle = load_parquet("lifestyle_data")
        total_rows += insert_lifestyle_data(connection, df_lifestyle)
        
        # =====================================================================
        # LOAD AND INSERT TRANSFORMATION TABLES
        # =====================================================================
        df_age_risk = load_parquet("age_risk_profile")
        total_rows += insert_age_risk_profile(connection, df_age_risk)
        
        df_bmi_risk = load_parquet("bmi_risk_table")
        total_rows += insert_bmi_risk_table(connection, df_bmi_risk)
        
        df_smoking_risk = load_parquet("smoking_risk_table")
        total_rows += insert_smoking_risk_table(connection, df_smoking_risk)
        
        df_clinical_markers = load_parquet("clinical_markers_table")
        total_rows += insert_clinical_markers_table(connection, df_clinical_markers)
        
        df_lifestyle_summary = load_parquet("lifestyle_summary_table")
        total_rows += insert_lifestyle_summary_table(connection, df_lifestyle_summary)
        
        # Close connection
        connection.close()
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | PostgreSQL Data Loading Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Total rows inserted: {total_rows}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | Data loading error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
