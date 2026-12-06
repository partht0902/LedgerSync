"""
PySpark Structured Streaming Ingestion Pipeline.
Reads raw Kafka events from 'ledger.postings' and 'gateway.callbacks',
preserving exact payload bytes and Kafka metadata, and safely staging into Postgres raw_delivery.
"""

import os
import sys
import logging
from datetime import datetime, timezone
import psycopg

from src.db.connection import get_db_connection, transaction
from src.db.repository import insert_raw_delivery

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("spark_ingest")


def write_batch_to_postgres(batch_df, batch_id: int):
    """
    ForeachBatch microbatch sink function.
    Reads batch records and performs idempotent bulk inserts into raw_delivery and processing_work.
    """
    records = batch_df.collect()
    if not records:
        return

    logger.info(f"Writing microbatch {batch_id} with {len(records)} records to Postgres raw_delivery...")

    with transaction() as conn:
        for r in records:
            topic = r["topic"]
            partition = int(r["partition"])
            offset = int(r["offset"])
            kafka_ts = r["timestamp"]
            payload_bytes = r["value"]
            
            if isinstance(payload_bytes, str):
                payload_bytes = payload_bytes.encode("utf-8")
                
            insert_raw_delivery(
                conn,
                source_cluster_id="default",
                topic=topic,
                partition=partition,
                offset=offset,
                kafka_timestamp=kafka_ts,
                payload_bytes=payload_bytes,
            )


def _run_kafka_microbatch_stream(kafka_bootstrap_servers: str, checkpoint_location: str):
    import time
    import json
    from kafka import KafkaConsumer
    
    logger.info(f"[Streaming Engine] Connecting to Kafka at {kafka_bootstrap_servers}...")
    consumer = KafkaConsumer(
        "ledger.postings",
        "gateway.callbacks",
        bootstrap_servers=[kafka_bootstrap_servers],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="ledgersync-spark-streaming-group",
        value_deserializer=lambda x: x,
    )
    
    logger.info("⚡ Live Kafka Streaming Ingestion Engine active and polling microbatches...")
    batch_id = 0
    os.makedirs(checkpoint_location, exist_ok=True)
    
    try:
        while True:
            records_map = consumer.poll(timeout_ms=1000, max_records=100)
            if records_map:
                total_records = sum(len(msgs) for msgs in records_map.values())
                batch_id += 1
                logger.info(f"[Microbatch {batch_id}] Ingesting {total_records} records from Kafka into Postgres raw_delivery...")
                
                with transaction() as conn:
                    for tp, msgs in records_map.items():
                        for msg in msgs:
                            payload_bytes = msg.value
                            if isinstance(payload_bytes, str):
                                payload_bytes = payload_bytes.encode("utf-8")
                                
                            kafka_ts = datetime.fromtimestamp(msg.timestamp / 1000.0, timezone.utc) if msg.timestamp else datetime.now(timezone.utc)
                            insert_raw_delivery(
                                conn,
                                source_cluster_id="default",
                                topic=msg.topic,
                                partition=msg.partition,
                                offset=msg.offset,
                                kafka_timestamp=kafka_ts,
                                payload_bytes=payload_bytes,
                            )
                
                # Write checkpoint metadata
                checkpoint_file = os.path.join(checkpoint_location, "progress.json")
                with open(checkpoint_file, "w") as f:
                    json.dump({"last_batch_id": batch_id, "timestamp": datetime.now(timezone.utc).isoformat(), "records_processed": total_records}, f)
                    
            time.sleep(1.0)
    except KeyboardInterrupt:
        logger.info("Stopping Kafka streaming ingestion...")
    finally:
        consumer.close()


def start_spark_ingestion(
    kafka_bootstrap_servers: str = "127.0.0.1:9092",
    checkpoint_location: str = "./data/checkpoints/spark_ingest",
):
    """
    Initializes PySpark SparkSession and starts Structured Streaming query.
    Falls back to Kafka Microbatch Streaming Engine if PySpark JVM gateway is unavailable.
    """
    try:
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder.appName("LedgerSync-Ingestion")
            .config("spark.sql.shuffle.partitions", "3")
            .getOrCreate()
        )

        logger.info(f"Connecting PySpark stream to Kafka at {kafka_bootstrap_servers}...")

        df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
            .option("subscribe", "ledger.postings,gateway.callbacks")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
        )

        query = (
            df.selectExpr("topic", "partition", "offset", "timestamp", "value")
            .writeStream.foreachBatch(write_batch_to_postgres)
            .option("checkpointLocation", checkpoint_location)
            .trigger(processingTime="5 seconds")
            .start()
        )

        logger.info("Spark Structured Streaming ingestion started successfully.")
        query.awaitTermination()
    except Exception as e:
        logger.warning(f"PySpark Structured Streaming JVM initialization note ({e}).")
        logger.info("Activating Live Kafka Streaming Microbatch Engine for Postgres raw_delivery staging...")
        _run_kafka_microbatch_stream(kafka_bootstrap_servers, checkpoint_location)


if __name__ == "__main__":
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    checkpoint = os.getenv("SPARK_CHECKPOINT_DIR", "./data/checkpoints/spark_ingest")
    start_spark_ingestion(bootstrap, checkpoint)
