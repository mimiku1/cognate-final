#!/usr/bin/env python3
"""
================================================================================
08_SQL_QUERIES.PY
================================================================================
Execute 7 advanced SQL queries on PostgreSQL for diabetes analysis.

Process: sql_queries
Status: Runs analytical queries and exports results to CSV

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time
from typing import List, Dict, Any, Tuple

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
import psycopg2

from config.settings import (
    POSTGRES_CONFIG,
    OUTPUT_DIR,
    setup_logger
)

# Initialize logger
logger = setup_logger("08_SQL_QUERIES")


# ============================================================================
# SQL QUERIES
# ============================================================================

QUERIES = {
    "Query 1 - Diagnosis Distribution": """
        SELECT 
            diagnosis, 
            COUNT(*) as patient_count,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as percentage
        FROM survey_data 
        GROUP BY diagnosis 
        ORDER BY patient_count DESC
    """,
    
    "Query 2 - Diabetes Risk by BMI Category": """
        SELECT 
            bmi_category, 
            total_patients, 
            diabetic_count,
            diabetic_pct, 
            avg_hba1c, 
            avg_glucose
        FROM bmi_risk_table 
        ORDER BY diabetic_pct DESC
    """,
    
    "Query 3 - Age Group and Gender Risk": """
        SELECT 
            age_group, 
            gender, 
            total_patients, 
            diabetic_pct,
            avg_hba1c, 
            avg_bmi, 
            avg_glucose
        FROM age_risk_profile 
        ORDER BY diabetic_pct DESC
    """,
    
    "Query 4 - Clinical Markers by Diagnosis": """
        SELECT 
            diagnosis, 
            avg_hba1c, 
            avg_bmi, 
            avg_urea,
            avg_chol, 
            avg_tg, 
            avg_hdl, 
            avg_ldl
        FROM clinical_markers_table 
        ORDER BY avg_hba1c DESC
    """,
    
    "Query 5 - Smoking History Impact": """
        SELECT 
            smoking_history, 
            total_patients, 
            diabetic_count,
            diabetic_pct, 
            avg_hba1c
        FROM smoking_risk_table 
        ORDER BY diabetic_pct DESC
    """,
    
    "Query 6 - Hypertension and Heart Disease Comorbidity": """
        SELECT 
            hypertension, 
            heart_disease, 
            COUNT(*) as total,
            SUM(CASE WHEN diagnosis='Diabetic' THEN 1 ELSE 0 END) as diabetic,
            ROUND(
                SUM(CASE WHEN diagnosis='Diabetic' THEN 1.0 ELSE 0 END) 
                / COUNT(*) * 100, 2
            ) as diabetic_pct
        FROM survey_data 
        GROUP BY hypertension, heart_disease
        ORDER BY diabetic_pct DESC
    """,
    
    "Query 7 - Lifestyle Factors by Diagnosis": """
        SELECT 
            diagnosis, 
            avg_activity_min, 
            avg_daily_steps,
            avg_dietary_score, 
            avg_stress, 
            avg_sleep, 
            total_patients
        FROM lifestyle_summary_table 
        ORDER BY diagnosis
    """
}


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


def execute_query(connection, query_name: str, query_sql: str) -> pd.DataFrame:
    """
    Execute a SQL query and return results as DataFrame.
    
    Args:
        connection: Database connection
        query_name: Name of the query for logging
        query_sql: SQL query string
    
    Returns:
        DataFrame with query results
    """
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    
    # Log the query
    logger.info("SQL:")
    for line in query_sql.strip().split('\n'):
        logger.info(f"  {line.strip()}")
    
    logger.info("-" * 50)
    
    try:
        # Execute query
        df = pd.read_sql(query_sql, connection)
        
        # Log results
        logger.info(f"RESULT | Rows returned: {len(df)}")
        logger.info("RESULT | Data:")
        
        for idx, row in df.iterrows():
            logger.info(f"  Row {idx}: {dict(row)}")
        
        logger.info("-" * 50)
        logger.info(f"SUCCESS | {query_name} completed")
        
        return df
        
    except Exception as e:
        logger.error(f"FAILED | Query error: {e}")
        raise


def save_combined_results(all_results: Dict[str, pd.DataFrame], filepath: str) -> None:
    """
    Save all query results to a single CSV file.
    
    Args:
        all_results: Dictionary of query name to DataFrame
        filepath: Output file path
    """
    logger.info(f"STARTED | Saving combined results to: {filepath}")
    
    # Create combined DataFrame with query name
    combined_dfs = []
    
    for query_name, df in all_results.items():
        df_copy = df.copy()
        df_copy.insert(0, 'query_name', query_name)
        combined_dfs.append(df_copy)
    
    # Concatenate all DataFrames
    combined = pd.concat(combined_dfs, ignore_index=True)
    combined.to_csv(filepath, index=False)
    
    logger.info(f"SUCCESS | Saved {len(combined)} total rows to {filepath}")


def save_individual_results(all_results: Dict[str, pd.DataFrame]) -> None:
    """
    Save each query result to individual CSV files.
    
    Args:
        all_results: Dictionary of query name to DataFrame
    """
    logger.info("STARTED | Saving individual query results")
    
    for idx, (query_name, df) in enumerate(all_results.items(), 1):
        # Create filename from query name
        filename = f"sql_query_{idx}.csv"
        filepath = os.path.join(OUTPUT_DIR, filename)
        
        df.to_csv(filepath, index=False)
        logger.info(f"SUCCESS | Saved {filename}: {len(df)} rows")


def main():
    """Main SQL queries workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | SQL Query Analysis")
    logger.info("=" * 70)
    
    start_time = time.time()
    all_results = {}
    
    try:
        # Connect to database
        connection = get_connection()
        
        # Execute each query
        for query_name, query_sql in QUERIES.items():
            try:
                df = execute_query(connection, query_name, query_sql)
                all_results[query_name] = df
            except Exception as e:
                logger.error(f"FAILED | {query_name}: {e}")
                continue
        
        # Close connection
        connection.close()
        
        # Save combined results
        combined_filepath = os.path.join(OUTPUT_DIR, "sql_query_results.csv")
        save_combined_results(all_results, combined_filepath)
        
        # Save individual results
        save_individual_results(all_results)
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | SQL Query Analysis Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Queries executed: {len(all_results)}")
        logger.info(f"RESULT | Output file: {combined_filepath}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | SQL query analysis error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
