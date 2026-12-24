"""Normalize OpenSky states from archived snapshots and Kafka messages."""

import hashlib
import json
import math
import re
from dataclasses import asdict

from airtraffic.ingestion.opensky import BoundingBox, state_events, validate_snapshot
from airtraffic.storage.minio import verify_snapshot


NUMERIC_FIELDS = {
    'latitude': (-90, 90), 'longitude': (-180, 180),
    'baro_altitude': (None, None), 'geo_altitude': (None, None),
    'velocity': (0, None), 'true_track': (0, 360),
    'vertical_rate': (None, None), 'time_position': (0, None),
    'last_contact': (0, None),
}


def scope_id_for(box):
    serialized = json.dumps(asdict(box), sort_keys=True).encode()
    return hashlib.sha256(serialized).hexdigest()[:16]


def normalize_observation(event):
    state = event['state']
    flags = []
    result = {key: event[key] for key in (
        'observation_id', 'snapshot_id', 'snapshot_time', 'event_time',
        'event_time_basis', 'collected_at', 'source_object')}
    result['schema_version'] = 1
    result['icao24'] = state['icao24'].lower()
    if not re.fullmatch('[0-9a-f]{6}', result['icao24']):
        flags.append('invalid_icao24')
    callsign = state.get('callsign')
    result['callsign'] = callsign.strip() or None if isinstance(callsign, str) else None
    for name, (lower, upper) in NUMERIC_FIELDS.items():
        value = state.get(name)
        valid = (isinstance(value, (int, float)) and not isinstance(value, bool)
                 and math.isfinite(value) and (lower is None or value >= lower)
                 and (upper is None or value <= upper))
        if name == 'true_track' and value == 360:
            valid = False
        if value is not None and not valid:
            flags.append(f'invalid_{name}')
        result[name] = float(value) if valid else None
    for name in ('latitude', 'longitude', 'velocity', 'baro_altitude', 'time_position', 'last_contact'):
        if result[name] is None:
            flags.append(f'missing_{name}')
    for name in ('time_position', 'last_contact'):
        if result[name] is not None and result[name] > result['snapshot_time']:
            flags.append(f'future_{name}')
    position_time = result['time_position']
    result['position_age_seconds'] = None if position_time is None else result['snapshot_time'] - position_time
    if result['position_age_seconds'] is not None and result['position_age_seconds'] > 15:
        flags.append('stale_position')
    result['snapshot_age_at_collection_seconds'] = result['collected_at'] - result['snapshot_time']
    if result['snapshot_age_at_collection_seconds'] < 0:
        flags.append('snapshot_after_collection')
    result['has_position'] = result['latitude'] is not None and result['longitude'] is not None
    result['on_ground'] = state.get('on_ground') if isinstance(state.get('on_ground'), bool) else None
    result['quality_flags'] = sorted(flags)
    return result


OBSERVATION_SCHEMA = '''observation_id string, snapshot_id string, snapshot_time long,
 event_time long, event_time_basis string, collected_at double, schema_version int,
 source_object struct<bucket:string,key:string,sha256:string>, scope_id string,
 icao24 string, callsign string, latitude double, longitude double,
 baro_altitude double, geo_altitude double, velocity double, true_track double,
 vertical_rate double, time_position double, last_contact double,
 position_age_seconds double, snapshot_age_at_collection_seconds double,
 has_position boolean, on_ground boolean, quality_flags array<string>'''
SILVER_SCHEMA = OBSERVATION_SCHEMA + ', event_timestamp timestamp'
BRONZE_SCHEMA = '''topic string, partition int, offset long, timestamp timestamp,
 payload string, parsed struct<observation:string,error:string>'''


SNAPSHOT_SCHEMA = 'scope_id string, snapshot_time long, observations array<string>'


def decode_snapshot(path, content):
    key = 'snapshots/' + path.rsplit('/snapshots/', 1)[-1]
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


def parse_envelope(payload, box):
    try:
        event = json.loads(payload)
        timestamp = event['snapshot_time']
        collected = event['collected_at']
        if (type(timestamp) is not int or timestamp < 0
                or type(collected) not in (int, float) or not math.isfinite(collected)):
            raise ValueError('invalid timestamps')
        expected, = state_events({'time': timestamp, 'states': [event['source_row']]}, box, collected)
        if any(event.get(key) != value for key, value in expected.items()):
            raise ValueError('envelope mismatch or unexpected bounding box')
        source = event['source_object']
        if not all(isinstance(source.get(key), str) and source[key] for key in ('bucket', 'key', 'sha256')):
            raise ValueError('missing source provenance')
        observation = normalize_observation(event)
        observation['scope_id'] = scope_id_for(box)
        return json.dumps(observation, allow_nan=False), None
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
        return None, f'{type(error).__name__}: {error}'
