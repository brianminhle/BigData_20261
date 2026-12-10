"""Archived snapshots decode for the history batch and freshness is reported honestly."""

from dataclasses import asdict
import hashlib
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import urlopen

from airtraffic.ingestion.opensky_api import BoundingBox, validate_snapshot
from airtraffic.processing.archived_states import decode_snapshot
from airtraffic.processing.state_vectors import scope_id_for
from airtraffic.serving.server import handler_for
from airtraffic.storage.snapshots import encode

INSIDE = ["abc123", "ABC123", "Vietnam", 100, 110, 105.1, 20.1,
          11000.0, False, 180.0, 90.0, 0.0, None, None, None, False, 0]
OUTSIDE = ["def456", "DEF456", "Laos", 100, 110, 101.0, 20.1,
           11000.0, False, 180.0, 90.0, 0.0, None, None, None, False, 0]


def archived(response, box=BoundingBox()):
    source = {"bounding_box": asdict(box), "response": response}
    digest = hashlib.sha256(encode(source)).hexdigest()
    document = {"schema_version": 1, "source_sha256": digest, "collected_at": 125.5, **source}
    return f"s3a://bucket/snapshots/opensky/{digest}.json", encode(document)


class HistoryDecodeTests(unittest.TestCase):
    def test_validate_snapshot(self):
        self.assertEqual(validate_snapshot({"time": 1, "states": None})["time"], 1)
        for bad in ([], {"time": "1", "states": []}, {"time": True, "states": []},
                    {"time": -1, "states": []}, {"time": 1}, {"time": 1, "states": {}}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_snapshot(bad)

    def test_scope_id_is_stable(self):
        scope = scope_id_for(BoundingBox())
        self.assertEqual(scope, scope_id_for(BoundingBox(8, 24, 102, 110)))
        self.assertRegex(scope, r"^[0-9a-f]{16}$")
        self.assertNotEqual(scope, scope_id_for(BoundingBox(lamin=9)))

    def test_decode_marks_rows_outside_scope(self):
        path, content = archived({"time": 120, "states": [INSIDE, OUTSIDE]})
        scope, snapshot_time, rows = decode_snapshot(path, content)
        self.assertEqual((scope, snapshot_time), (scope_id_for(BoundingBox()), 120))
        inside = {row["icao24"]: row["inside_scope"] for row in map(json.loads, rows)}
        self.assertEqual(inside, {"abc123": True, "def456": False})

    def test_decode_rejects_tampered_snapshot(self):
        path, content = archived({"time": 120, "states": [INSIDE]})
        with self.assertRaises(ValueError):
            decode_snapshot(path, content.replace(b"ABC123", b"XYZ999"))
        with self.assertRaises(ValueError):
            decode_snapshot("s3a://bucket/snapshots/opensky/other.json", content)


class MemoryStore:
    def __init__(self):
        self.objects = {}

    def save(self, snapshot, box, collected_at):
        source = {"bounding_box": asdict(box), "response": snapshot}
        digest = hashlib.sha256(encode(source)).hexdigest()
        key = f"snapshots/opensky/{digest}.json"
        self.objects[key] = {"schema_version": 1, "source_sha256": digest, "collected_at": collected_at, **source}
        return key

    def load_verified(self, key):
        from airtraffic.storage.snapshots import verify_snapshot
        return verify_snapshot(self.objects[key], key)


class TransferTests(unittest.TestCase):
    def document(self, **changes):
        return {"response": {"time": 120, "states": [INSIDE]}, "bounding_box": asdict(BoundingBox()),
                "collected_at": 125.5, **changes}

    def test_archive_stores_verified_snapshot(self):
        from airtraffic.jobs.transfer_snapshot import archive
        store = MemoryStore()
        result = archive(store, self.document())
        self.assertEqual(result["snapshot_time"], 120)
        self.assertIn(result["snapshot"], store.objects)

    def test_archive_rejects_invalid_documents(self):
        from airtraffic.jobs.transfer_snapshot import archive
        bad_documents = (self.document(collected_at=0), self.document(collected_at="now"),
                         self.document(response={"time": 120, "states": [["short"]]}),
                         {"response": {"time": 120, "states": []}})
        for document in bad_documents:
            with self.subTest(document=document), self.assertRaises(ValueError):
                archive(MemoryStore(), document)


class FreshnessTests(unittest.TestCase):
    def check(self, latest):
        with tempfile.TemporaryDirectory() as directory:
            view = Path(directory) / "view.json"
            view.write_text(json.dumps({"latest_snapshot": latest}))
            server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for(str(view), freshness_limit=600))
            server.RequestHandlerClass.log_message = lambda *_: None
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                url = f"http://127.0.0.1:{server.server_address[1]}/freshnessz"
                try:
                    with urlopen(url, timeout=5) as response:
                        return response.status, json.load(response)
                except HTTPError as error:
                    return error.code, json.load(error)
            finally:
                server.shutdown()
                server.server_close()

    def test_recent_snapshot_is_fresh(self):
        status, body = self.check(int(time.time()) - 30)
        self.assertEqual((status, body["status"]), (200, "fresh"))

    def test_old_or_missing_snapshot_is_stale(self):
        for latest in (int(time.time()) - 601, None):
            with self.subTest(latest=latest):
                status, body = self.check(latest)
                self.assertEqual((status, body["status"]), (503, "stale"))


if __name__ == "__main__":
    unittest.main()
