#!/usr/bin/env python3
"""
================================================================================
04_ML_MODEL.PY
================================================================================
Logistic Regression model to predict diabetes risk using PySpark MLlib.

Process: ml_model
Status: Trains model, evaluates performance, and saves predictions

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import time

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    SPARK_CONFIG,
    PROCESSED_DIR,
    OUTPUT_DIR,
    POSTGRES_CONFIG,
    setup_logger
)

# Initialize logger
logger = setup_logger("04_ML_MODEL")


def create_spark_session():
    """
    Create and configure SparkSession.
    
    Returns:
        Configured SparkSession
    """
    logger.info("STARTED | Creating SparkSession")
    
    from pyspark.sql import SparkSession
    
    builder = SparkSession.builder.appName(f"{SPARK_CONFIG['appName']}_ML")
    
    for key, value in SPARK_CONFIG.items():
        if key != "appName":
            builder = builder.config(key, value)
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    logger.info("SUCCESS | SparkSession created")
    return spark


def load_survey_data(spark, path: str):
    """
    Load survey data from Parquet.
    
    Args:
        spark: SparkSession
        path: Path to Parquet files
    
    Returns:
        DataFrame
    """
    logger.info("STARTED | Loading survey data from Parquet")
    
    parquet_path = os.path.join(path, "survey_data")
    df = spark.read.parquet(parquet_path)
    
    count = df.count()
    logger.info(f"SUCCESS | Loaded {count} records")
    
    return df


def prepare_features(df):
    """
    Prepare features for ML model.
    
    Args:
        df: Input DataFrame
    
    Returns:
        DataFrame with features column
    """
    from pyspark.sql.functions import col, when
    from pyspark.ml.feature import VectorAssembler
    
    logger.info("STARTED | Preparing features for ML model")
    
    # Create diabetes_label (0/1)
    df = df.withColumn(
        "diabetes_label",
        when(col("diagnosis") == "Diabetic", 1.0).otherwise(0.0)
    )
    
    # Define feature columns
    feature_columns = [
        "age",
        "bmi",
        "hba1c",
        "blood_glucose_level",
        "hypertension",
        "heart_disease"
    ]
    
    logger.info(f"RESULT | Feature columns: {feature_columns}")
    
    # Create VectorAssembler
    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol="features",
        handleInvalid="skip"
    )
    
    # Transform data
    df_features = assembler.transform(df)
    
    logger.info(f"SUCCESS | Features prepared: {df_features.count()} rows")
    
    return df_features, feature_columns


def train_model(df, seed: int = 42):
    """
    Train Logistic Regression model.
    
    Args:
        df: DataFrame with features
        seed: Random seed for reproducibility
    
    Returns:
        Trained model, test data, training data
    """
    from pyspark.ml.classification import LogisticRegression
    
    logger.info("STARTED | Training Logistic Regression model")
    
    # Split data 80/20
    train_data, test_data = df.randomSplit([0.8, 0.2], seed=seed)
    
    train_count = train_data.count()
    test_count = test_data.count()
    
    logger.info(f"RESULT | Training set: {train_count} rows")
    logger.info(f"RESULT | Test set: {test_count} rows")
    
    # Create and train model
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="diabetes_label",
        maxIter=100,
        regParam=0.01,
        elasticNetParam=0.0
    )
    
    model = lr.fit(train_data)
    
    logger.info("SUCCESS | Model training complete")
    
    return model, train_data, test_data


def evaluate_model(model, test_data, feature_columns: list):
    """
    Evaluate model performance.
    
    Args:
        model: Trained model
        test_data: Test DataFrame
        feature_columns: List of feature column names
    
    Returns:
        Predictions DataFrame
    """
    from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
    
    logger.info("STARTED | Evaluating model performance")
    
    # Make predictions
    predictions = model.transform(test_data)
    
    # AUC-ROC
    auc_evaluator = BinaryClassificationEvaluator(
        labelCol="diabetes_label",
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )
    auc_roc = auc_evaluator.evaluate(predictions)
    
    # Accuracy
    acc_evaluator = MulticlassClassificationEvaluator(
        labelCol="diabetes_label",
        predictionCol="prediction",
        metricName="accuracy"
    )
    accuracy = acc_evaluator.evaluate(predictions)
    
    logger.info(f"RESULT | AUC-ROC: {auc_roc:.4f}")
    logger.info(f"RESULT | Accuracy: {accuracy:.4f}")
    
    # Feature coefficients
    logger.info("-" * 50)
    logger.info("RESULT | Feature Coefficients:")
    coefficients = model.coefficients.toArray()
    for feature, coef in zip(feature_columns, coefficients):
        logger.info(f"  {feature}: {coef:.6f}")
    
    logger.info(f"RESULT | Intercept: {model.intercept:.6f}")
    
    return predictions


def create_predictions_by_group(df, model):
    """
    Create predictions aggregated by age group and gender.
    
    Args:
        df: Full dataset with features
        model: Trained model
    
    Returns:
        Aggregated predictions DataFrame
    """
    from pyspark.sql.functions import col, when, avg, round as spark_round
    
    logger.info("STARTED | Creating predictions by age group and gender")
    
    # Make predictions on full dataset
    predictions = model.transform(df)
    
    # Add age_group
    predictions = predictions.withColumn(
        "age_group",
        when(col("age") < 30, "Under 30")
        .when((col("age") >= 30) & (col("age") < 45), "30-44")
        .when((col("age") >= 45) & (col("age") < 60), "45-59")
        .otherwise("60 and above")
    )
    
    # Group by age_group and gender
    df_grouped = predictions.groupBy("age_group", "gender").agg(
        spark_round(avg("prediction") * 100, 2).alias("predicted_diabetic_pct"),
        spark_round(avg("diabetes_label") * 100, 2).alias("actual_diabetic_pct")
    )
    
    count = df_grouped.count()
    logger.info(f"SUCCESS | Created {count} prediction groups")
    
    # Show results
    logger.info("RESULT | Predictions by age group and gender:")
    for row in df_grouped.collect():
        logger.info(f"  {row}")
    
    return df_grouped


def save_predictions_to_csv(df, filepath: str):
    """
    Save predictions to CSV file.
    
    Args:
        df: Predictions DataFrame
        filepath: Output file path
    """
    import pandas as pd
    
    logger.info(f"STARTED | Saving predictions to CSV: {filepath}")
    
    # Convert to pandas
    pdf = df.toPandas()
    pdf.to_csv(filepath, index=False)
    
    logger.info(f"SUCCESS | Saved {len(pdf)} rows to {filepath}")


def save_predictions_to_postgres(df, config: dict):
    """
    Save predictions to PostgreSQL database.
    
    Args:
        df: Predictions DataFrame
        config: PostgreSQL configuration
    """
    import psycopg2
    
    logger.info("STARTED | Saving predictions to PostgreSQL")
    
    # Convert to pandas
    pdf = df.toPandas()
    
    try:
        connection = psycopg2.connect(**config)
        cursor = connection.cursor()
        
        # Clear existing data
        cursor.execute("DELETE FROM ml_predictions")
        
        # Insert new predictions
        insert_query = """
            INSERT INTO ml_predictions 
            (age_group, gender, predicted_diabetic_pct, actual_diabetic_pct)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
        """
        
        rows_inserted = 0
        for _, row in pdf.iterrows():
            cursor.execute(insert_query, (
                row['age_group'],
                row['gender'],
                float(row['predicted_diabetic_pct']),
                float(row['actual_diabetic_pct'])
            ))
            rows_inserted += 1
        
        connection.commit()
        cursor.close()
        connection.close()
        
        logger.info(f"SUCCESS | Inserted {rows_inserted} rows to PostgreSQL")
        
    except Exception as e:
        logger.error(f"FAILED | PostgreSQL save error: {e}")
        raise


def main():
    """Main ML workflow."""
    logger.info("=" * 70)
    logger.info("STARTED | Machine Learning Pipeline")
    logger.info("=" * 70)
    
    start_time = time.time()
    
    # Create SparkSession
    spark = create_spark_session()
    
    try:
        # =====================================================================
        # LOAD DATA
        # =====================================================================
        df = load_survey_data(spark, PROCESSED_DIR)
        
        # =====================================================================
        # PREPARE FEATURES
        # =====================================================================
        df_features, feature_columns = prepare_features(df)
        
        # =====================================================================
        # TRAIN MODEL
        # =====================================================================
        model, train_data, test_data = train_model(df_features)
        
        # =====================================================================
        # EVALUATE MODEL
        # =====================================================================
        predictions = evaluate_model(model, test_data, feature_columns)
        
        # =====================================================================
        # CREATE PREDICTIONS BY GROUP
        # =====================================================================
        df_grouped = create_predictions_by_group(df_features, model)
        
        # =====================================================================
        # SAVE PREDICTIONS
        # =====================================================================
        csv_path = os.path.join(OUTPUT_DIR, "ml_predictions.csv")
        save_predictions_to_csv(df_grouped, csv_path)
        
        # Try to save to PostgreSQL (may fail if DB not available)
        try:
            save_predictions_to_postgres(df_grouped, POSTGRES_CONFIG)
        except Exception as e:
            logger.warning(f"WARNING | Could not save to PostgreSQL: {e}")
        
        # =====================================================================
        # SUMMARY
        # =====================================================================
        elapsed = time.time() - start_time
        
        logger.info("=" * 70)
        logger.info("SUCCESS | ML Pipeline Complete")
        logger.info("=" * 70)
        logger.info(f"RESULT | Predictions saved to: {csv_path}")
        logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
        logger.info("=" * 70)
        
        return 0
        
    except Exception as e:
        logger.error(f"FAILED | ML Pipeline error: {e}")
        raise
        
    finally:
        # Stop SparkSession
        spark.stop()
        logger.info("SUCCESS | SparkSession stopped")


if __name__ == "__main__":
    sys.exit(main())
