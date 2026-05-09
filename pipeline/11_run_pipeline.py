#!/usr/bin/env python3
"""
================================================================================
11_RUN_PIPELINE.PY
================================================================================
Orchestrate all pipeline steps automatically.

Process: run_pipeline
Status: Runs all scripts in sequence with timing and logging

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import subprocess
import time
from datetime import datetime
from typing import List, Tuple, Dict, Any

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    BASE_DIR,
    PIPELINE_LOG_FILE,
    setup_logger
)

# Initialize logger
logger = setup_logger("11_RUN_PIPELINE", PIPELINE_LOG_FILE)

# Pipeline steps configuration
PIPELINE_STEPS = [
    {
        "name": "Data Ingestion",
        "script": "ingestion/01_data_ingestion.py",
        "description": "Load and explore all datasets"
    },
    {
        "name": "Kafka Simulator",
        "script": "ingestion/02_kafka_simulator.py",
        "description": "Simulate streaming data ingestion"
    },
    {
        "name": "ETL with Spark",
        "script": "processing/03_etl_spark.py",
        "description": "Clean data and create transformations"
    },
    {
        "name": "PostgreSQL Load",
        "script": "storage/06_postgres_load.py",
        "description": "Load data into PostgreSQL tables"
    },
    {
        "name": "MongoDB Insert",
        "script": "storage/07_mongo_insert.py",
        "description": "Insert risk profiles into MongoDB"
    },
    {
        "name": "ML Model",
        "script": "processing/04_ml_model.py",
        "description": "Train and evaluate ML model"
    },
    {
        "name": "SQL Queries",
        "script": "queries/08_sql_queries.py",
        "description": "Execute analytical SQL queries"
    },
    {
        "name": "NoSQL Queries",
        "script": "queries/09_nosql_queries.py",
        "description": "Execute MongoDB queries"
    },
    {
        "name": "Export to Looker",
        "script": "dashboard/10_export_to_looker.py",
        "description": "Export CSVs for dashboard"
    }
]


def print_banner(text: str, char: str = "=") -> None:
    """
    Print a banner message.
    
    Args:
        text: Text to display
        char: Character for border
    """
    border = char * 70
    logger.info(border)
    logger.info(f"  {text}")
    logger.info(border)


def run_step(step: Dict[str, str], step_num: int, total_steps: int) -> Tuple[bool, float]:
    """
    Run a single pipeline step.
    
    Args:
        step: Step configuration dict
        step_num: Current step number
        total_steps: Total number of steps
    
    Returns:
        Tuple of (success, duration_seconds)
    """
    name = step["name"]
    script = step["script"]
    description = step["description"]
    
    logger.info("")
    print_banner(f"STEP {step_num}/{total_steps}: {name}")
    logger.info(f"Script: {script}")
    logger.info(f"Description: {description}")
    logger.info("-" * 70)
    
    script_path = os.path.join(BASE_DIR, script)
    
    if not os.path.exists(script_path):
        logger.error(f"FAILED | Script not found: {script_path}")
        return False, 0.0
    
    start_time = time.time()
    
    try:
        # Run the script
        result = subprocess.run(
            [sys.executable, script_path],
            capture_output=True,
            text=True,
            cwd=BASE_DIR
        )
        
        duration = time.time() - start_time
        
        # Log output
        if result.stdout:
            for line in result.stdout.strip().split('\n'):
                logger.info(f"  {line}")
        
        if result.returncode == 0:
            logger.info("-" * 70)
            logger.info(f"SUCCESS | {name} completed in {duration:.2f} seconds")
            return True, duration
        else:
            logger.error(f"FAILED | {name} returned exit code {result.returncode}")
            if result.stderr:
                for line in result.stderr.strip().split('\n'):
                    logger.error(f"  {line}")
            return False, duration
            
    except Exception as e:
        duration = time.time() - start_time
        logger.error(f"FAILED | {name} error: {e}")
        return False, duration


def log_to_file(step_name: str, status: str, duration: float) -> None:
    """
    Append step result to pipeline log file.
    
    Args:
        step_name: Name of the step
        status: SUCCESS or FAILED
        duration: Duration in seconds
    """
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    log_entry = f"{timestamp} | {step_name} | {status} | {duration:.2f}s\n"
    
    # Ensure directory exists
    os.makedirs(os.path.dirname(PIPELINE_LOG_FILE), exist_ok=True)
    
    with open(PIPELINE_LOG_FILE, 'a') as f:
        f.write(log_entry)


def main():
    """Main pipeline orchestration."""
    logger.info("")
    print_banner("DIABETES BIG DATA ANALYTICS PIPELINE", "=")
    logger.info(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Base directory: {BASE_DIR}")
    logger.info(f"Total steps: {len(PIPELINE_STEPS)}")
    
    total_start_time = time.time()
    step_results: List[Dict[str, Any]] = []
    
    # Run each step
    for idx, step in enumerate(PIPELINE_STEPS, 1):
        success, duration = run_step(step, idx, len(PIPELINE_STEPS))
        
        status = "SUCCESS" if success else "FAILED"
        step_results.append({
            "name": step["name"],
            "status": status,
            "duration": duration
        })
        
        # Log to file
        log_to_file(step["name"], status, duration)
        
        # Exit on failure
        if not success:
            logger.error("")
            print_banner("PIPELINE FAILED", "!")
            logger.error(f"Failed at step {idx}: {step['name']}")
            logger.error("Check the logs above for error details.")
            return 1
    
    # Calculate total duration
    total_duration = time.time() - total_start_time
    
    # Print summary
    logger.info("")
    print_banner("PIPELINE COMPLETE", "=")
    logger.info(f"Finished at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Total duration: {total_duration:.2f} seconds ({total_duration/60:.1f} minutes)")
    logger.info("")
    logger.info("Step Summary:")
    logger.info("-" * 50)
    
    for result in step_results:
        status_icon = "[OK]" if result["status"] == "SUCCESS" else "[FAIL]"
        logger.info(f"  {status_icon} {result['name']}: {result['duration']:.2f}s")
    
    logger.info("-" * 50)
    logger.info("")
    logger.info("Output files are available in: data_lake/output/")
    logger.info("Pipeline log saved to: pipeline/pipeline_log.txt")
    logger.info("")
    print_banner("ALL STEPS COMPLETED SUCCESSFULLY", "=")
    
    return 0


if __name__ == "__main__":
    sys.exit(main())
