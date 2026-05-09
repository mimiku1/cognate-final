#!/usr/bin/env python3
"""
================================================================================
10_EXPORT_TO_LOOKER.PY
================================================================================
Export all outputs as CSVs for Looker Studio visualization.

Process: export_to_looker
Status: Creates dashboard-ready CSV files from Parquet data

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time
from typing import Tuple

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd

from config.settings import (
    PROCESSED_DIR,
    OUTPUT_DIR,
    setup_logger
)

# Initialize logger
logger = setup_logger("10_EXPORT_TO_LOOKER")


def export_parquet_to_csv(parquet_name: str, csv_name: str, sample_rows: int = None) -> Tuple[int, int]:
    """
    Export Parquet file to CSV.
    
    Args:
        parquet_name: Name of the Parquet folder
        csv_name: Output CSV filename
        sample_rows: Optional limit on rows to export
    
    Returns:
        Tuple of (rows, columns) exported
    """
    parquet_path = os.path.join(PROCESSED_DIR, parquet_name)
    csv_path = os.path.join(OUTPUT_DIR, csv_name)
    
    logger.info(f"STARTED | Exporting {parquet_name} to {csv_name}")
    
    try:
        # Load Parquet
        df = pd.read_parquet(parquet_path)
        
        # Sample if specified
        if sample_rows and len(df) > sample_rows:
            df = df.head(sample_rows)
            logger.info(f"RESULT | Sampled first {sample_rows} rows")
        
        # Export to CSV
        df.to_csv(csv_path, index=False)
        
        logger.info(f"SUCCESS | Exported {csv_name}: {len(df)} rows x {len(df.columns)} columns")
        return len(df), len(df.columns)
        
    except Exception as e:
        logger.error(f"FAILED | Error exporting {parquet_name}: {e}")
        raise


def verify_ml_predictions() -> bool:
    """
    Verify that ml_predictions.csv exists.
    
    Returns:
        True if file exists
    """
    filepath = os.path.join(OUTPUT_DIR, "ml_predictions.csv")
    
    if os.path.exists(filepath):
        df = pd.read_csv(filepath)
        logger.info(f"SUCCESS | Verified ml_predictions.csv: {len(df)} rows")
        return True
    else:
        logger.warning("WARNING | ml_predictions.csv not found")
        return False


def create_dashboard_summary() -> Tuple[int, int]:
    """
    Create dashboard summary by merging age_risk_profile with ml_predictions.
    
    Returns:
        Tuple of (rows, columns) in summary
    """
    logger.info("STARTED | Creating dashboard summary")
    
    # Load age_risk_profile
    age_risk_path = os.path.join(PROCESSED_DIR, "age_risk_profile")
    df_age_risk = pd.read_parquet(age_risk_path)
    
    # Load ml_predictions
    ml_path = os.path.join(OUTPUT_DIR, "ml_predictions.csv")
    
    if os.path.exists(ml_path):
        df_ml = pd.read_csv(ml_path)
        
        # Merge on age_group and gender
        df_summary = pd.merge(
            df_age_risk,
            df_ml,
            on=['age_group', 'gender'],
            how='left'
        )
    else:
        logger.warning("WARNING | ml_predictions.csv not found, using age_risk_profile only")
        df_summary = df_age_risk
    
    # Save to CSV
    output_path = os.path.join(OUTPUT_DIR, "dashboard_summary.csv")
    df_summary.to_csv(output_path, index=False)
    
    logger.info(f"SUCCESS | Created dashboard_summary.csv: {len(df_summary)} rows x {len(df_summary.columns)} columns")
    return len(df_summary), len(df_summary.columns)


def main():
    """Main export workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | Export to Looker Studio")
    logger.info("=" * 70)
    
    start_time = time.time()
    files_exported = 0
    total_rows = 0
    
    try:
        # =====================================================================
        # EXPORT TRANSFORMATION TABLES
        # =====================================================================
        logger.info("-" * 50)
        logger.info("STARTED | Exporting transformation tables")
        logger.info("-" * 50)
        
        rows, _ = export_parquet_to_csv("age_risk_profile", "age_risk_profile.csv")
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("bmi_risk_table", "bmi_risk_table.csv")
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("smoking_risk_table", "smoking_risk_table.csv")
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("clinical_markers_table", "clinical_markers_table.csv")
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("lifestyle_summary_table", "lifestyle_summary_table.csv")
        files_exported += 1
        total_rows += rows
        
        # =====================================================================
        # EXPORT CLEANED DATASETS
        # =====================================================================
        logger.info("-" * 50)
        logger.info("STARTED | Exporting cleaned datasets")
        logger.info("-" * 50)
        
        # Survey data - sample first 10000 rows
        rows, _ = export_parquet_to_csv("survey_data", "survey_data_sample.csv", sample_rows=10000)
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("clinical_data", "clinical_data.csv")
        files_exported += 1
        total_rows += rows
        
        rows, _ = export_parquet_to_csv("lifestyle_data", "lifestyle_data.csv")
        files_exported += 1
        total_rows += rows
        
        # =====================================================================
        # VERIFY ML PREDICTIONS
        # =====================================================================
        logger.info("-" * 50)
        logger.info("STARTED | Verifying ml_predictions.csv")
        logger.info("-" * 50)
        
        verify_ml_predictions()
        
        # =====================================================================
        # CREATE DASHBOARD SUMMARY
        # =====================================================================
        logger.info("-" * 50)
        logger.info("STARTED | Creating dashboard summary")
        logger.info("-" * 50)
        
        rows, _ = create_dashboard_summary()
        files_exported += 1
        total_rows += rows
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | Export to Looker Studio Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Files exported: {files_exported}")
        logger.info(f"RESULT | Total rows: {total_rows}")
        logger.info(f"RESULT | Output directory: {OUTPUT_DIR}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        # List all exported files
        logger.info("RESULT | Exported files:")
        for filename in sorted(os.listdir(OUTPUT_DIR)):
            if filename.endswith('.csv'):
                filepath = os.path.join(OUTPUT_DIR, filename)
                size_kb = os.path.getsize(filepath) / 1024
                logger.info(f"  - {filename} ({size_kb:.1f} KB)")
        
        logger.info("=" * 70)
        logger.info("All CSVs ready for Looker Studio!")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | Export error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
