#!/usr/bin/env python3
"""
================================================================================
00_TEST_CONNECTIONS.PY
================================================================================
Verify database connections before running the pipeline.

Process: test_connections
Status: Tests PostgreSQL and MongoDB connectivity

Python 3.13 Compatible
================================================================================
"""

import sys
import os

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config.settings import (
    POSTGRES_CONFIG, 
    MONGO_URI, 
    MONGO_DB,
    setup_logger
)

# Initialize logger
logger = setup_logger("00_TEST_CONNECTIONS")


def test_postgresql() -> bool:
    """
    Test PostgreSQL database connection.
    
    Returns:
        True if connection successful, False otherwise
    """
    logger.info("STARTED | Testing PostgreSQL connection...")
    
    try:
        import psycopg2
        
        connection = psycopg2.connect(**POSTGRES_CONFIG)
        cursor = connection.cursor()
        cursor.execute("SELECT version();")
        version = cursor.fetchone()[0]
        
        cursor.close()
        connection.close()
        
        logger.info(f"SUCCESS | PostgreSQL connected successfully")
        logger.info(f"SUCCESS | Version: {version[:50]}...")
        return True
        
    except ImportError as e:
        logger.error(f"FAILED | psycopg2 not installed: {e}")
        return False
    except Exception as e:
        logger.error(f"FAILED | PostgreSQL connection error: {e}")
        return False


def test_mongodb() -> bool:
    """
    Test MongoDB database connection.
    
    Returns:
        True if connection successful, False otherwise
    """
    logger.info("STARTED | Testing MongoDB connection...")
    
    try:
        from pymongo import MongoClient
        from pymongo.errors import ConnectionFailure
        
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        
        # Force connection attempt
        client.admin.command('ping')
        
        # Get server info
        server_info = client.server_info()
        version = server_info.get('version', 'unknown')
        
        client.close()
        
        logger.info(f"SUCCESS | MongoDB connected successfully")
        logger.info(f"SUCCESS | Version: {version}")
        return True
        
    except ImportError as e:
        logger.error(f"FAILED | pymongo not installed: {e}")
        return False
    except Exception as e:
        logger.error(f"FAILED | MongoDB connection error: {e}")
        return False


def test_spark() -> bool:
    """
    Test PySpark availability.
    
    Returns:
        True if Spark is available, False otherwise
    """
    logger.info("STARTED | Testing PySpark availability...")
    
    try:
        from pyspark.sql import SparkSession
        
        # Quick test - just check import works
        logger.info("SUCCESS | PySpark is available")
        return True
        
    except ImportError as e:
        logger.error(f"FAILED | PySpark not installed: {e}")
        return False
    except Exception as e:
        logger.error(f"WARNING | PySpark test warning: {e}")
        return True  # Import worked, other issues may be config


def test_data_files() -> bool:
    """
    Test that required data files exist.
    
    Returns:
        True if all files exist, False otherwise
    """
    from config.settings import (
        RAW_DIR, 
        DATASET_CLINICAL, 
        DATASET_SURVEY, 
        DATASET_LIFESTYLE
    )
    
    logger.info("STARTED | Checking data files...")
    
    datasets = [
        (DATASET_CLINICAL, "Clinical dataset"),
        (DATASET_SURVEY, "Survey dataset"),
        (DATASET_LIFESTYLE, "Lifestyle dataset")
    ]
    
    all_exist = True
    for filename, description in datasets:
        filepath = os.path.join(RAW_DIR, filename)
        if os.path.exists(filepath):
            size_mb = os.path.getsize(filepath) / (1024 * 1024)
            logger.info(f"SUCCESS | {description}: {filename} ({size_mb:.2f} MB)")
        else:
            logger.error(f"FAILED | {description}: {filename} NOT FOUND")
            all_exist = False
    
    return all_exist


def main():
    """Run all connection tests."""
    logger.info("=" * 70)
    logger.info("STARTED | Connection Tests")
    logger.info("=" * 70)
    
    results = {
        "PostgreSQL": test_postgresql(),
        "MongoDB": test_mongodb(),
        "PySpark": test_spark(),
        "Data Files": test_data_files()
    }
    
    logger.info("=" * 70)
    logger.info("RESULTS | Connection Test Summary")
    logger.info("=" * 70)
    
    all_passed = True
    for service, passed in results.items():
        status = "PASSED" if passed else "FAILED"
        logger.info(f"{service}: {status}")
        if not passed:
            all_passed = False
    
    logger.info("=" * 70)
    
    if all_passed:
        logger.info("SUCCESS | All connection tests passed!")
        return 0
    else:
        logger.warning("WARNING | Some tests failed. Check the logs above.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
