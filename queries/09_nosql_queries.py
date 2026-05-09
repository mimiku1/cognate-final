#!/usr/bin/env python3
"""
================================================================================
09_NOSQL_QUERIES.PY
================================================================================
Execute 6 MongoDB queries on patient_risk_profiles collection.

Process: nosql_queries
Status: Runs analytical queries on MongoDB documents

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time
import json
from typing import List, Dict, Any

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pymongo import MongoClient

from config.settings import (
    MONGO_URI,
    MONGO_DB,
    setup_logger
)

# Initialize logger
logger = setup_logger("09_NOSQL_QUERIES")

# Collection name
COLLECTION_NAME = "patient_risk_profiles"


def get_connection():
    """
    Create MongoDB connection.
    
    Returns:
        MongoDB database and collection
    """
    logger.info("STARTED | Connecting to MongoDB")
    
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        client.admin.command('ping')
        
        db = client[MONGO_DB]
        collection = db[COLLECTION_NAME]
        
        logger.info(f"SUCCESS | Connected to MongoDB collection: {COLLECTION_NAME}")
        return db, collection, client
        
    except Exception as e:
        logger.error(f"FAILED | MongoDB connection error: {e}")
        raise


def format_doc(doc: Dict[str, Any]) -> str:
    """
    Format a document for logging.
    
    Args:
        doc: MongoDB document
    
    Returns:
        Formatted string
    """
    # Convert ObjectId to string
    doc_copy = dict(doc)
    if '_id' in doc_copy:
        doc_copy['_id'] = str(doc_copy['_id'])
    return json.dumps(doc_copy, indent=2)


def query_high_risk_groups(collection) -> List[Dict[str, Any]]:
    """
    Query 1: High risk groups (risk_level="High").
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of matching documents
    """
    query_name = "Query 1 - High Risk Groups"
    query = {"risk_level": "High"}
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info(f"Query: {json.dumps(query)}")
    logger.info("-" * 50)
    
    results = list(collection.find(query))
    
    logger.info(f"RESULT | Found {len(results)} high risk groups:")
    for doc in results:
        logger.info(f"  {doc['age_group']} / {doc['gender']}: {doc['diabetic_pct']}% diabetic")
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def query_high_hba1c(collection) -> List[Dict[str, Any]]:
    """
    Query 2: Groups with avg_hba1c > 6.0.
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of matching documents
    """
    query_name = "Query 2 - Groups with High HbA1c"
    query = {"avg_hba1c": {"$gt": 6.0}}
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info(f"Query: {json.dumps(query)}")
    logger.info("-" * 50)
    
    results = list(collection.find(query))
    
    logger.info(f"RESULT | Found {len(results)} groups with avg_hba1c > 6.0:")
    for doc in results:
        logger.info(f"  {doc['age_group']} / {doc['gender']}: avg_hba1c = {doc['avg_hba1c']}")
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def query_top_diabetic_groups(collection) -> List[Dict[str, Any]]:
    """
    Query 3: Top 5 groups by diabetic percentage.
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of matching documents
    """
    query_name = "Query 3 - Top 5 by Diabetic Percentage"
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info("Query: sort by diabetic_pct DESC, limit 5")
    logger.info("-" * 50)
    
    results = list(collection.find().sort("diabetic_pct", -1).limit(5))
    
    logger.info(f"RESULT | Top 5 groups by diabetic percentage:")
    for idx, doc in enumerate(results, 1):
        logger.info(
            f"  {idx}. {doc['age_group']} / {doc['gender']}: "
            f"{doc['diabetic_pct']}% diabetic ({doc['total_patients']} patients)"
        )
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def query_comorbidity_risk(collection) -> List[Dict[str, Any]]:
    """
    Query 4: Groups with high hypertension and heart disease rates.
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of matching documents
    """
    query_name = "Query 4 - High Comorbidity Risk"
    query = {
        "hypertension_pct": {"$gt": 10},
        "heart_disease_pct": {"$gt": 5}
    }
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info(f"Query: {json.dumps(query)}")
    logger.info("-" * 50)
    
    results = list(collection.find(query))
    
    logger.info(f"RESULT | Found {len(results)} groups with high comorbidity:")
    for doc in results:
        logger.info(
            f"  {doc['age_group']} / {doc['gender']}: "
            f"hypertension={doc['hypertension_pct']}%, "
            f"heart_disease={doc['heart_disease_pct']}%"
        )
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def aggregate_by_risk_level(collection) -> List[Dict[str, Any]]:
    """
    Query 5: Aggregate statistics by risk level.
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of aggregation results
    """
    query_name = "Query 5 - Aggregate by Risk Level"
    
    pipeline = [
        {
            "$group": {
                "_id": "$risk_level",
                "count": {"$sum": 1},
                "avg_diabetic_pct": {"$avg": "$diabetic_pct"},
                "avg_hba1c": {"$avg": "$avg_hba1c"},
                "avg_bmi": {"$avg": "$avg_bmi"}
            }
        },
        {"$sort": {"avg_diabetic_pct": -1}}
    ]
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info("Pipeline: $group by risk_level, calculate averages")
    logger.info("-" * 50)
    
    results = list(collection.aggregate(pipeline))
    
    logger.info(f"RESULT | Risk level aggregation:")
    for doc in results:
        logger.info(
            f"  {doc['_id']}: "
            f"count={doc['count']}, "
            f"avg_diabetic_pct={doc['avg_diabetic_pct']:.2f}%, "
            f"avg_hba1c={doc['avg_hba1c']:.2f}"
        )
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def aggregate_by_gender(collection) -> List[Dict[str, Any]]:
    """
    Query 6: Aggregate statistics by gender.
    
    Args:
        collection: MongoDB collection
    
    Returns:
        List of aggregation results
    """
    query_name = "Query 6 - Aggregate by Gender"
    
    pipeline = [
        {
            "$group": {
                "_id": "$gender",
                "total_patients": {"$sum": "$total_patients"},
                "avg_diabetic_pct": {"$avg": "$diabetic_pct"},
                "avg_glucose": {"$avg": "$avg_glucose"}
            }
        },
        {"$sort": {"_id": 1}}
    ]
    
    logger.info("=" * 70)
    logger.info(f"STARTED | {query_name}")
    logger.info("=" * 70)
    logger.info("Pipeline: $group by gender, calculate totals and averages")
    logger.info("-" * 50)
    
    results = list(collection.aggregate(pipeline))
    
    logger.info(f"RESULT | Gender aggregation:")
    for doc in results:
        logger.info(
            f"  {doc['_id']}: "
            f"total_patients={doc['total_patients']}, "
            f"avg_diabetic_pct={doc['avg_diabetic_pct']:.2f}%, "
            f"avg_glucose={doc['avg_glucose']:.2f}"
        )
    
    logger.info(f"SUCCESS | {query_name} completed")
    return results


def main():
    """Main NoSQL queries workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | MongoDB Query Analysis")
    logger.info("=" * 70)
    
    start_time = time.time()
    query_count = 0
    
    try:
        # Connect to MongoDB
        db, collection, client = get_connection()
        
        # Execute each query
        query_high_risk_groups(collection)
        query_count += 1
        
        query_high_hba1c(collection)
        query_count += 1
        
        query_top_diabetic_groups(collection)
        query_count += 1
        
        query_comorbidity_risk(collection)
        query_count += 1
        
        aggregate_by_risk_level(collection)
        query_count += 1
        
        aggregate_by_gender(collection)
        query_count += 1
        
        # Close connection
        client.close()
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | MongoDB Query Analysis Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Queries executed: {query_count}")
        logger.info(f"RESULT | Collection: {COLLECTION_NAME}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | MongoDB query analysis error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
