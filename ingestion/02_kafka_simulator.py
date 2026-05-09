#!/usr/bin/env python3
"""
================================================================================
02_KAFKA_SIMULATOR.PY
================================================================================
Simulate Kafka producer-consumer streaming pattern for diabetes risk data.

Process: kafka_simulator
Status: Simulates real-time streaming using Python queue and threading

Python 3.13 Compatible
================================================================================
"""

import sys
import os
import json
import time
import threading
from queue import Queue
from typing import List, Dict, Any

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
from config.settings import (
    RAW_DIR,
    OUTPUT_DIR,
    DATASET_SURVEY,
    setup_logger
)

# Initialize logger
logger = setup_logger("02_KAFKA_SIMULATOR")

# Topic configuration
TOPIC_NAME = "diabetes-risk-topic"
NUM_RECORDS = 50


class KafkaProducerSimulator:
    """
    Simulates a Kafka producer publishing diabetes risk records.
    """
    
    def __init__(self, queue: Queue, topic: str):
        """
        Initialize the producer simulator.
        
        Args:
            queue: Shared queue to publish messages to
            topic: Topic name for logging
        """
        self.queue = queue
        self.topic = topic
        self.published_count = 0
        
        logger.info(f"STARTED | Producer initialized for topic: {topic}")
    
    def publish(self, df: pd.DataFrame, num_records: int) -> int:
        """
        Publish records from DataFrame to the queue.
        
        Args:
            df: Source DataFrame
            num_records: Number of records to publish
        
        Returns:
            Number of records published
        """
        logger.info(f"STARTED | Publishing {num_records} records to topic: {self.topic}")
        
        for idx in range(min(num_records, len(df))):
            row = df.iloc[idx]
            
            # Create message payload
            message = {
                "record_id": idx + 1,
                "gender": row["gender"],
                "age": float(row["age"]),
                "hypertension": int(row["hypertension"]),
                "heart_disease": int(row["heart_disease"]),
                "smoking_history": row["smoking_history"],
                "bmi": float(row["bmi"]),
                "HbA1c_level": float(row["HbA1c_level"]),
                "blood_glucose_level": int(row["blood_glucose_level"]),
                "diabetes": int(row["diabetes"]),
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            
            # Publish to queue
            self.queue.put(json.dumps(message))
            self.published_count += 1
            
            # Log publication
            logger.info(
                f"PRODUCER | Published record {idx + 1}: "
                f"{message['gender']} age={message['age']} "
                f"HbA1c={message['HbA1c_level']} "
                f"glucose={message['blood_glucose_level']} "
                f"diabetes={message['diabetes']}"
            )
            
            # Simulate network delay
            time.sleep(0.02)
        
        # Signal end of stream
        self.queue.put(None)
        
        logger.info(f"SUCCESS | Published {self.published_count} records to topic: {self.topic}")
        return self.published_count


class KafkaConsumerSimulator:
    """
    Simulates a Kafka consumer reading diabetes risk records.
    """
    
    def __init__(self, queue: Queue, topic: str):
        """
        Initialize the consumer simulator.
        
        Args:
            queue: Shared queue to read messages from
            topic: Topic name for logging
        """
        self.queue = queue
        self.topic = topic
        self.consumed_records: List[Dict[str, Any]] = []
        self.consumed_count = 0
        
        logger.info(f"STARTED | Consumer initialized for topic: {topic}")
    
    def consume(self) -> List[Dict[str, Any]]:
        """
        Consume records from the queue.
        
        Returns:
            List of consumed records
        """
        logger.info(f"STARTED | Consuming from topic: {self.topic}")
        
        while True:
            message = self.queue.get()
            
            # Check for end signal
            if message is None:
                break
            
            # Parse message
            record = json.loads(message)
            self.consumed_records.append(record)
            self.consumed_count += 1
            
            # Log consumption
            logger.info(
                f"CONSUMER | Consumed record {record['record_id']}: "
                f"{record['gender']} age={record['age']}"
            )
            
            self.queue.task_done()
        
        logger.info(f"SUCCESS | Consumed {self.consumed_count} records from topic: {self.topic}")
        return self.consumed_records
    
    def save_to_csv(self, filepath: str) -> None:
        """
        Save consumed records to CSV file.
        
        Args:
            filepath: Output file path
        """
        logger.info(f"STARTED | Saving consumed records to: {filepath}")
        
        if not self.consumed_records:
            logger.warning("WARNING | No records to save")
            return
        
        df = pd.DataFrame(self.consumed_records)
        df.to_csv(filepath, index=False)
        
        logger.info(f"SUCCESS | Saved {len(df)} records to: {filepath}")


def run_streaming_pipeline() -> None:
    """
    Run the complete producer-consumer streaming pipeline.
    """
    logger.info("=" * 70)
    logger.info("STARTED | Kafka Streaming Simulation")
    logger.info("=" * 70)
    
    start_time = time.time()
    
    # =========================================================================
    # LOAD SOURCE DATA
    # =========================================================================
    logger.info("STARTED | Loading source dataset")
    
    survey_path = os.path.join(RAW_DIR, DATASET_SURVEY)
    df = pd.read_csv(survey_path)
    
    logger.info(f"SUCCESS | Loaded {len(df)} records from survey dataset")
    
    # =========================================================================
    # INITIALIZE COMPONENTS
    # =========================================================================
    message_queue = Queue()
    producer = KafkaProducerSimulator(message_queue, TOPIC_NAME)
    consumer = KafkaConsumerSimulator(message_queue, TOPIC_NAME)
    
    # =========================================================================
    # START CONSUMER THREAD
    # =========================================================================
    logger.info("STARTED | Starting consumer thread")
    
    consumer_thread = threading.Thread(target=consumer.consume)
    consumer_thread.start()
    
    # =========================================================================
    # RUN PRODUCER
    # =========================================================================
    published = producer.publish(df, NUM_RECORDS)
    
    # =========================================================================
    # WAIT FOR CONSUMER TO COMPLETE
    # =========================================================================
    consumer_thread.join()
    
    # =========================================================================
    # SAVE OUTPUT
    # =========================================================================
    output_path = os.path.join(OUTPUT_DIR, "kafka_stream_output.csv")
    consumer.save_to_csv(output_path)
    
    # =========================================================================
    # SUMMARY
    # =========================================================================
    elapsed = time.time() - start_time
    
    logger.info("=" * 70)
    logger.info("SUCCESS | Kafka Streaming Simulation Complete")
    logger.info("=" * 70)
    logger.info(f"RESULT | Topic: {TOPIC_NAME}")
    logger.info(f"RESULT | Published records: {producer.published_count}")
    logger.info(f"RESULT | Consumed records: {consumer.consumed_count}")
    logger.info(f"RESULT | Output file: {output_path}")
    logger.info(f"RESULT | Execution time: {elapsed:.2f} seconds")
    logger.info("=" * 70)


def main():
    """Main entry point."""
    try:
        run_streaming_pipeline()
        return 0
    except Exception as e:
        logger.error(f"FAILED | Streaming pipeline error: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
