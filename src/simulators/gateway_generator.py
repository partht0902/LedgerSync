"""
Synthetic Gateway Event Generator.
Produces simulated payment gateway callbacks to Kafka topic 'gateway.callbacks'.
"""

import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional, Dict, Any

try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("gateway_generator")


def generate_gateway_event(
    txn_ref: str,
    event_id: Optional[str] = None,
    source_status: str = "SUCCESS",
    amount_minor: int = 100000,
    currency: str = "INR",
    source_version: int = 1,
    operation_id: str = "PAYMENT",
    operation_type: str = "PAYMENT",
    original_operation_id: Optional[str] = None,
    event_time: Optional[datetime] = None,
) -> Dict[str, Any]:
    if event_id is None:
        event_id = str(uuid.uuid4())
    if event_time is None:
        event_time = datetime.now(timezone.utc)

    return {
        "schema_version": 1,
        "event_id": event_id,
        "source_system": "GATEWAY",
        "bank_id": "DEMO_BANK",
        "channel": "SIMULATED_UPI",
        "txn_ref": txn_ref,
        "operation_id": operation_id,
        "operation_type": operation_type,
        "original_operation_id": original_operation_id,
        "source_version": source_version,
        "event_type": "STATE_UPDATE",
        "source_status": source_status,
        "amount_minor": amount_minor,
        "currency": currency,
        "event_time": event_time.isoformat(),
        "produced_at": datetime.now(timezone.utc).isoformat(),
    }


class GatewayEventProducer:
    def __init__(self, bootstrap_servers: str = "localhost:9092", topic: str = "gateway.callbacks"):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.producer = None
        if KafkaProducer is not None:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                )
                logger.info(f"Connected KafkaProducer for {topic} at {bootstrap_servers}")
            except Exception as e:
                logger.warning(f"Could not connect to Kafka at {bootstrap_servers}: {e}. Operating in dry-run mode.")

    def send_event(self, event: Dict[str, Any]) -> str:
        txn_ref = event["txn_ref"]
        if self.producer:
            self.producer.send(self.topic, key=txn_ref, value=event)
            self.producer.flush()
            logger.info(f"[Kafka Sent] {self.topic} key={txn_ref} event_id={event['event_id']}")
        else:
            logger.info(f"[Dry Run] {self.topic} key={txn_ref} event_id={event['event_id']} payload={event}")
        return event["event_id"]


if __name__ == "__main__":
    producer = GatewayEventProducer()
    logger.info("Generating sample synthetic gateway events...")
    for i in range(1, 6):
        txn_ref = f"TXN-{i:06d}"
        event = generate_gateway_event(txn_ref=txn_ref, amount_minor=100000 + i * 500)
        producer.send_event(event)
        time.sleep(0.5)
