"""Filter pre-aggregated views without summing distinct counts across cells."""

from airtraffic.config import WINDOW_SECONDS


def freshest_first(windows):
    """Scope ids, the one with the latest window first, so a new collection box becomes the default."""
    latest = {}
    for row in windows:
        latest[row['scope_id']] = max(latest.get(row['scope_id'], row['window_start']), row['window_start'])
    return sorted(latest, key=lambda scope: (-latest[scope], scope))


def query_view(view, params):
    scopes = view.get('scopes', freshest_first(view['windows']))
    scope = params.get('scope', [scopes[0] if scopes else ''])[0]
    if scopes and scope not in scopes:
        raise ValueError('Unknown scope')
    start, end = time_range(view['latest_snapshot'], params)
    def selected(rows):
        return [row for row in rows if row['scope_id'] == scope and start <= row['window_start'] < end]
    windows, cells = selected(view['windows']), selected(view['cells'])
    observations = sum(row['observations'] for row in windows)
    return dict(generated_at=view['generated_at'], latest_snapshot=view['latest_snapshot'],
                scopes=scopes, scope=scope, windows=windows, cells=cells,
                summary=dict(observations=observations,
                             with_position=sum(row['with_position'] for row in windows),
                             stale_positions=sum(row['stale_positions'] for row in windows),
                             peak_window_aircraft=max((row['distinct_aircraft'] for row in windows), default=None)))


def time_range(latest_snapshot, params):
    if 'hours' in params:
        hours = int(params['hours'][0])
        if not 1 <= hours <= 168 or 'start' in params or 'end' in params:
            raise ValueError('Use hours 1–168 or an explicit range')
        end = ((latest_snapshot or 0) // WINDOW_SECONDS + 1) * WINDOW_SECONDS
        start = max(0, end - hours * 3600)
    else:
        start = int(params.get('start', ['0'])[0])
        end = int(params.get('end', [str(2**53)])[0])
    if start < 0 or end <= start or start % WINDOW_SECONDS or (end != 2**53 and end % WINDOW_SECONDS):
        raise ValueError('Use a valid time range aligned to 5-minute boundaries')
    return start, end
