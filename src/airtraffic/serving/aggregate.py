"""Prepare bounded dashboard views using committed Spark file-sink outputs."""

import time
from pyspark.sql import functions as F

from airtraffic.analytics.aircraft_density import regional_windows
from airtraffic.serving.history import merge_density


def bounded_rows(frame, limit=20000):
    rows = frame.limit(limit + 1).collect()
    if len(rows) > limit:
        raise ValueError('Dashboard export exceeds row limit; reduce --hours')
    return [row.asDict() for row in rows]


def build_view(silver, gold, hours=24, *, history=None):
    latest = silver.agg(F.max('snapshot_time')).first()[0]
    if history is not None:
        batch_latest = history.windows.agg(F.max('last_snapshot')).first()[0]
        if batch_latest is not None:
            latest = batch_latest if latest is None else max(latest, batch_latest)
    if latest is None:
        return dict(generated_at=int(time.time()), latest_snapshot=None, hours=hours, windows=[], cells=[])
    cutoff = (latest - hours * 3600) // 300 * 300
    observations = silver.where(F.col('snapshot_time') >= cutoff)
    windows = regional_windows(observations)
    cells = gold.where(F.col('window_start') >= cutoff)
    if history is not None:
        windows = merge_density(windows, history.windows.where(F.col('window_start') >= cutoff), history.coverage)
        cells = merge_density(cells, history.cells.where(F.col('window_start') >= cutoff), history.coverage)
    return dict(generated_at=int(time.time()), latest_snapshot=latest, hours=hours,
                windows=bounded_rows(windows.orderBy('scope_id', 'window_start')),
                cells=bounded_rows(cells.orderBy('scope_id', 'window_start', 'cell_lat_min', 'cell_lon_min')))
