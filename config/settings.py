"""
================================================================================
CONFIGURATION SETTINGS
================================================================================
Centralized configuration for the Diabetes Big Data Analytics Pipeline.
All other scripts import from this module - never hardcode credentials or paths.

Python 3.13 Compatible
================================================================================
"""

import os
import logging
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# ================================================================================
# LOGGING CONFIGURATION
# ================================================================================

def setup_logger(name: str, log_file: str = None) -> logging.Logger:
    """
    Configure and return a logger with detailed formatting.
    
    Args:
        name: Logger name (usually __name__ or script name)
        log_file: Optional path to log file
    
    Returns:
        Configured logger instance
    """
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    
    # Prevent duplicate handlers
    if logger.handlers:
        return logger
    
    # Create formatter with timestamp, process name, and status
    formatter = logging.Formatter(
        fmt='%(asctime)s | %(name)s | %(levelname)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    # File handler (if specified)
    if log_file:
        file_handler = logging.FileHandler(log_file, mode='a', encoding='utf-8')
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    return logger


# ================================================================================
# DIRECTORY PATHS
# ================================================================================

# Base directory (diabetes-bigdata folder)
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Data lake directories
RAW_DIR = os.path.join(BASE_DIR, "data_lake", "raw")
PROCESSED_DIR = os.path.join(BASE_DIR, "data_lake", "processed")
OUTPUT_DIR = os.path.join(BASE_DIR, "data_lake", "output")

# Pipeline log file
PIPELINE_LOG_FILE = os.path.join(BASE_DIR, "pipeline", "pipeline_log.txt")

# Create directories if they don't exist
for directory in [RAW_DIR, PROCESSED_DIR, OUTPUT_DIR]:
    os.makedirs(directory, exist_ok=True)


# ================================================================================
# DATASET FILENAMES
# ================================================================================

DATASET_CLINICAL = "dataset_of_diabetes.csv"
DATASET_SURVEY = "diabetes_prediction_dataset.csv"
DATASET_LIFESTYLE = "diabetes_synthetic_dataset.csv"


# ================================================================================
# POSTGRESQL CONFIGURATION
# ================================================================================

POSTGRES_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "diabetes_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres")
}


# ================================================================================
# MONGODB CONFIGURATION
# ================================================================================

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "diabetes_db")


# ================================================================================
# SPARK CONFIGURATION
# ================================================================================

SPARK_CONFIG = {
    "appName": "DiabetesRiskAnalytics",
    "spark.driver.memory": "4g",
    "spark.executor.memory": "4g",
    "spark.sql.legacy.timeParserPolicy": "LEGACY",
    "spark.sql.debug.maxToStringFields": "100",
    "spark.sql.session.timeZone": "UTC",
    "spark.ui.showConsoleProgress": "false"
}


# ================================================================================
# CONFIRMATION MESSAGE
# ================================================================================

# Initialize config logger
_config_logger = setup_logger("CONFIG")
_config_logger.info("Settings loaded successfully")
_config_logger.info(f"BASE_DIR: {BASE_DIR}")
_config_logger.info(f"RAW_DIR: {RAW_DIR}")
_config_logger.info(f"PROCESSED_DIR: {PROCESSED_DIR}")
_config_logger.info(f"OUTPUT_DIR: {OUTPUT_DIR}")
