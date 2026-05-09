#!/usr/bin/env python3
"""
================================================================================
07_MONGO_INSERT.PY
================================================================================
Insert patient risk summaries into MongoDB.

Process: mongo_insert
Status: Creates patient_risk_profiles collection with aggregated data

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

import pandas as pd
from pymongo import MongoClient

from config.settings import (
    MONGO_URI,
    MONGO_DB,
    PROCESSED_DIR,
    setup_logger
)

# Initialize logger
logger = setup_logger("07_MONGO_INSERT")


def get_connection():
    """
    Create MongoDB connection.
    
    Returns:
        MongoDB database instance
    """
    logger.info("STARTED | Connecting to MongoDB")
    
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        
        # Force connection attempt
        client.admin.command('ping')
        
        db = client[MONGO_DB]
        logger.info(f"SUCCESS | Connected to MongoDB database: {MONGO_DB}")
        return db, client
        
    except Exception as e:
        logger.error(f"FAILED | MongoDB connection error: {e}")
        raise


def load_survey_data() -> pd.DataFrame:
    """
    Load survey data from Parquet.
    
    Returns:
        DataFrame with survey data
    """
    parquet_path = os.path.join(PROCESSED_DIR, "survey_data")
    logger.info(f"STARTED | Loading survey data from: {parquet_path}")
    
    try:
        df = pd.read_parquet(parquet_path)
        logger.info(f"SUCCESS | Loaded {len(df)} records")
        return df
    except Exception as e:
        logger.error(f"FAILED | Error loading survey data: {e}")
        raise


def create_age_groups(df: pd.DataFrame) -> pd.DataFrame:
    """
    Add age_group column to DataFrame.
    
    Args:
        df: Input DataFrame
    
    Returns:
        DataFrame with age_group column
    """
    logger.info("STARTED | Creating age groups")
    
    def categorize_age(age: float) -> str:
        if age < 30:
            return "Under 30"
        elif age < 45:
            return "30-44"
        elif age < 60:
            return "45-59"
        else:
            return "60 and above"
    
    df['age_group'] = df['age'].apply(categorize_age)
    
    logger.info("SUCCESS | Age groups created")
    return df


def calculate_risk_level(diabetic_pct: float) -> str:
    """
    Determine risk level based on diabetic percentage.
    
    Args:
        diabetic_pct: Percentage of diabetic patients
    
    Returns:
        Risk level string
    """
    if diabetic_pct >= 20:
        return "High"
    elif diabetic_pct >= 10:
        return "Medium"
    else:
        return "Low"


def build_patient_risk_profiles(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """
    Build patient risk profile documents for MongoDB.
    
    Args:
        df: DataFrame with survey data and age groups
    
    Returns:
        List of documents to insert
    """
    logger.info("STARTED | Building patient risk profiles")
    
    documents = []
    
    # Group by age_group and gender
    grouped = df.groupby(['age_group', 'gender'])
    
    for (age_group, gender), group in grouped:
        total_patients = len(group)
        
        # Calculate diabetes counts
        diabetic_count = len(group[group['diagnosis'] == 'Diabetic'])
        non_diabetic_count = total_patients - diabetic_count
        diabetic_pct = round((diabetic_count / total_patients) * 100, 2) if total_patients > 0 else 0
        
        # Calculate averages
        avg_hba1c = round(group['hba1c'].mean(), 2)
        avg_bmi = round(group['bmi'].mean(), 2)
        avg_glucose = round(group['blood_glucose_level'].mean(), 2)
        
        # Calculate condition percentages
        hypertension_pct = round((group['hypertension'].sum() / total_patients) * 100, 2) if total_patients > 0 else 0
        heart_disease_pct = round((group['heart_disease'].sum() / total_patients) * 100, 2) if total_patients > 0 else 0
        
        # Determine risk level
        risk_level = calculate_risk_level(diabetic_pct)
        
        # Build document
        doc = {
            "age_group": age_group,
            "gender": gender,
            "total_patients": int(total_patients),
            "diabetic_count": int(diabetic_count),
            "non_diabetic_count": int(non_diabetic_count),
            "diabetic_pct": float(diabetic_pct),
            "avg_hba1c": float(avg_hba1c),
            "avg_bmi": float(avg_bmi),
            "avg_glucose": float(avg_glucose),
            "hypertension_pct": float(hypertension_pct),
            "heart_disease_pct": float(heart_disease_pct),
            "risk_level": risk_level,
            "created_at": pd.Timestamp.now().isoformat()
        }
        
        documents.append(doc)
        logger.info(f"RESULT | Built profile: {age_group} / {gender} - Risk: {risk_level}")
    
    logger.info(f"SUCCESS | Built {len(documents)} patient risk profiles")
    return documents


def insert_documents(db, documents: List[Dict[str, Any]]) -> int:
    """
    Insert documents into MongoDB collection.
    
    Args:
        db: MongoDB database instance
        documents: List of documents to insert
    
    Returns:
        Number of documents inserted
    """
    collection_name = "patient_risk_profiles"
    
    logger.info(f"STARTED | Inserting documents into {collection_name}")
    
    # Drop and recreate collection
    if collection_name in db.list_collection_names():
        db.drop_collection(collection_name)
        logger.info(f"SUCCESS | Dropped existing collection: {collection_name}")
    
    collection = db[collection_name]
    
    # Insert documents
    result = collection.insert_many(documents)
    inserted_count = len(result.inserted_ids)
    
    logger.info(f"SUCCESS | Inserted {inserted_count} documents into {collection_name}")
    
    # Print sample documents
    logger.info("-" * 50)
    logger.info("RESULT | Sample documents:")
    for doc in collection.find().limit(2):
        # Convert ObjectId to string for logging
        doc['_id'] = str(doc['_id'])
        logger.info(f"  {json.dumps(doc, indent=2)}")
    
    return inserted_count


def main():
    """Main MongoDB insertion workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | MongoDB Data Insertion")
    logger.info("=" * 70)
    
    start_time = time.time()
    
    try:
        # Connect to MongoDB
        db, client = get_connection()
        
        # Load survey data
        df = load_survey_data()
        
        # Create age groups
        df = create_age_groups(df)
        
        # Build patient risk profiles
        documents = build_patient_risk_profiles(df)
        
        # Insert documents
        inserted_count = insert_documents(db, documents)
        
        # Close connection
        client.close()
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | MongoDB Data Insertion Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Documents inserted: {inserted_count}")
        logger.info(f"RESULT | Collection: patient_risk_profiles")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | MongoDB insertion error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
