"""Capture OpenSky from a connected host and archive it through the lab outbox."""

import argparse
from dataclasses import asdict
import json
import math
import sys
import time

from airtraffic.ingestion.credentials import load_credentials
from airtraffic.ingestion.opensky_api import BoundingBox, OpenSkyClient, state_events, validate_snapshot
from airtraffic.storage.state_connection import connect_store


def capture(box, credentials_file):
    client = OpenSkyClient(*load_credentials(credentials_file))
    snapshot = client.snapshot(box)
    return {'response': snapshot, 'bounding_box': asdict(box), 'collected_at': time.time()}


def archive(store, document):
    try:
        box = BoundingBox(**document['bounding_box'])
        collected_at = document['collected_at']
        if type(collected_at) not in (int, float) or not math.isfinite(collected_at) or collected_at <= 0:
            raise ValueError('Invalid collection time')
        response = validate_snapshot(document['response'])
        for _ in state_events(response, box, collected_at):
            pass  # Check every row before putting an external capture into the outbox.
    except (KeyError, TypeError, OverflowError) as error:
        raise ValueError('Invalid OpenSky snapshot transfer document') from error
    key = store.save(response, box, collected_at)
    store.load_verified(key)
    return {'snapshot': key, 'snapshot_time': response['time']}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    capture_args = commands.add_parser('capture')
    capture_args.add_argument('--credentials-file')
    capture_args.add_argument('--bbox', nargs=4, type=float, default=[8, 24, 102, 110])
    archive_args = commands.add_parser('archive')
    archive_args.add_argument('--insecure', action='store_true')
    args = parser.parse_args()

    if args.command == 'capture':
        result = capture(BoundingBox(*args.bbox), args.credentials_file)
    else:
        store = connect_store(insecure=args.insecure)
        store.ensure_bucket()
        result = archive(store, json.load(sys.stdin))
    print(json.dumps(result, allow_nan=False), flush=True)


if __name__ == '__main__':
    main()
