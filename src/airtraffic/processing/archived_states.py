"""Decode immutable OpenSky snapshot objects for the independent Spark batch."""

import json

from airtraffic.ingestion.opensky_api import BoundingBox, state_events, validate_snapshot
from airtraffic.processing.state_vectors import normalize_observation, scope_id_for
from airtraffic.storage.snapshots import verify_snapshot


SNAPSHOT_SCHEMA = 'scope_id string, snapshot_time long, observations array<string>'


def decode_snapshot(path, content):
    key = 'snapshots/opensky/' + path.rsplit('/', 1)[-1]
    document = verify_snapshot(json.loads(content), key)
    response = validate_snapshot(document['response'])
    box = BoundingBox(**document['bounding_box'])
    scope = scope_id_for(box)
    rows = []
    for event in state_events(response, box, document['collected_at']):
        event['source_object'] = {'key': key, 'sha256': document['source_sha256']}
        observation = normalize_observation(event)
        latitude, longitude = observation['latitude'], observation['longitude']
        inside = (observation['has_position'] and box.lamin <= latitude <= box.lamax
                  and box.lomin <= longitude <= box.lomax)
        rows.append(json.dumps(dict(observation, scope_id=scope, inside_scope=inside), allow_nan=False))
    return scope, response['time'], rows
