"""Durable snapshot outbox. Run one writer per bucket/prefix."""

from dataclasses import asdict
import hashlib
import io
import json
import os


# One prefix per collection area: a new topic must not replay the archive of an older area.
SNAPSHOT_PREFIX = "snapshots/world/"


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def verify_snapshot(document, key):
    source = {"bounding_box": document["bounding_box"], "response": document["response"]}
    digest = hashlib.sha256(encode(source)).hexdigest()
    if document["source_sha256"] != digest or not key.startswith("snapshots/") \
            or key.rsplit("/", 1)[-1] != f"{digest}.json":
        raise ValueError("Snapshot checksum mismatch")
    return document


class SnapshotStore:
    def __init__(self, client, bucket, prefix=SNAPSHOT_PREFIX):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix

    def ensure_bucket(self):
        if not self.client.bucket_exists(self.bucket):
            raise ValueError(f"Create the destination bucket first: {self.bucket}")

    def exists(self, key):
        from minio.error import S3Error

        try:
            self.client.stat_object(self.bucket, key)
            return True
        except S3Error as error:
            if error.code in {"NoSuchKey", "NoSuchObject"}:
                return False
            raise

    def write(self, key, document):
        content = encode(document)
        self.client.put_object(self.bucket, key, io.BytesIO(content), len(content),
                               content_type="application/json")

    def read(self, key):
        response = self.client.get_object(self.bucket, key)
        try:
            return json.loads(response.read())
        finally:
            response.close()
            response.release_conn()

    def save(self, snapshot, box, collected_at):
        source = {"bounding_box": asdict(box), "response": snapshot}
        digest = hashlib.sha256(encode(source)).hexdigest()
        key = f"{self.prefix}{digest}.json"
        if not self.exists(key):
            self.write(key, {"schema_version": 1, "source_sha256": digest,
                             "collected_at": collected_at, **source})
        return key

    @staticmethod
    def receipt_prefix(topic):
        return f"published/{hashlib.sha256(topic.encode()).hexdigest()}/"

    @classmethod
    def receipt_key(cls, key, topic):
        return cls.receipt_prefix(topic) + key.rsplit("/", 1)[-1]

    def pending(self, topic):
        # Compare paginated listings instead of issuing one HEAD per historical snapshot.
        prefix = self.receipt_prefix(topic)
        published = self.client.list_objects(self.bucket, prefix=prefix, recursive=True)
        receipts = {item.object_name.removeprefix(prefix) for item in published}
        for item in self.client.list_objects(self.bucket, prefix=self.prefix, recursive=True):
            key = item.object_name
            if key.endswith(".json") and key.rsplit("/", 1)[-1] not in receipts:
                yield key

    def published(self, key, topic, count):
        self.write(self.receipt_key(key, topic), {"snapshot_key": key, "topic": topic,
                                               "acknowledged": count})

    def load_verified(self, key):
        return verify_snapshot(self.read(key), key)


def connect_store(endpoint=None, bucket=None, insecure=False):
    from minio import Minio
    from urllib3 import PoolManager, Timeout

    endpoint = endpoint or os.getenv('AIRTRAFFIC_MINIO_ENDPOINT')
    bucket = bucket or os.getenv('AIRTRAFFIC_STATES_BUCKET', 'airtraffic-states')
    access = os.getenv('AIRTRAFFIC_MINIO_ACCESS_KEY')
    secret = os.getenv('AIRTRAFFIC_MINIO_SECRET_KEY')
    if not endpoint or not access or not secret:
        raise ValueError('Set MinIO endpoint, AIRTRAFFIC_MINIO_ACCESS_KEY and AIRTRAFFIC_MINIO_SECRET_KEY')
    client = Minio(endpoint, access_key=access, secret_key=secret, secure=not insecure,
                   http_client=PoolManager(timeout=Timeout(connect=10, read=60), retries=2))
    return SnapshotStore(client, bucket, os.getenv('AIRTRAFFIC_SNAPSHOT_PREFIX', SNAPSHOT_PREFIX))
