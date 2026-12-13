"""Archive OpenSky snapshots and record delivery only after Kafka acknowledgements."""

import json
import logging
import time
from collections import deque

from airtraffic.ingestion.opensky import BoundingBox, state_events


def create_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers, client_id="airtraffic-raw-ingestion",
        acks="all", enable_idempotence=True, max_in_flight_requests_per_connection=1,
        compression_type="gzip", linger_ms=10, max_block_ms=10000,
        request_timeout_ms=10000, delivery_timeout_ms=30000,
        allow_auto_create_topics=False,
    )


def publish_states(events, producer, topic: str, max_pending: int = 100) -> int:
    if max_pending < 1:
        raise ValueError("max_pending must be positive")
    pending = deque()
    acknowledged = 0
    for payload in events:
        key = payload["observation_id"]
        value = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
        pending.append(producer.send(topic, key=key.encode(), value=value))
        if len(pending) >= max_pending:
            pending.popleft().get(timeout=35)
            acknowledged += 1
    while pending:
        pending.popleft().get(timeout=35)
        acknowledged += 1
    return acknowledged


LOGGER = logging.getLogger(__name__)


def publish_snapshot(store, producer, topic, key):
    document = store.load_verified(key)
    events = list(state_events(document["response"], BoundingBox(**document["bounding_box"]),
                               document["collected_at"]))
    for event in events:
        event["source_object"] = {"bucket": store.bucket, "key": key,
                                  "sha256": document["source_sha256"]}
    count = publish_states(events, producer, topic)
    store.published(key, topic, count)
    LOGGER.info("Published snapshot=%s acknowledged=%s", key, count)
    return count


def publish_pending(store, producer, topic):
    return sum(publish_snapshot(store, producer, topic, key) for key in store.pending(topic))


def collect_once(client, producer, box, topic, store):
    start = time.monotonic()
    recovered = publish_pending(store, producer, topic)
    LOGGER.info("Outbox checked in %.2fs, recovered=%s", time.monotonic() - start, recovered)

    start = time.monotonic()
    snapshot = client.snapshot(box)
    LOGGER.info("OpenSky snapshot received in %.2fs", time.monotonic() - start)

    start = time.monotonic()
    key = store.save(snapshot, box, time.time())
    if not store.exists(store.receipt_key(key, topic)):
        recovered += publish_snapshot(store, producer, topic, key)
    LOGGER.info("Snapshot processing finished in %.2fs", time.monotonic() - start)
    return recovered
