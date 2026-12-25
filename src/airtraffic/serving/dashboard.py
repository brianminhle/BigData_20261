"""Build dashboard views from committed stream and batch data."""

import logging
import re
import time
from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

from airtraffic.analytics.density import COVERAGE_SCHEMA, GOLD_SCHEMA, WINDOW_SCHEMA, regional_windows
from airtraffic.config import DENSITY_ROW_LIMIT, MAP_HOURS, MOVEMENT_ROW_LIMIT, WINDOW_SECONDS
from airtraffic.processing.states import SILVER_SCHEMA
from airtraffic.storage.spark import latest_snapshot, read_since


@dataclass(frozen=True)
class HistoryView:
    coverage: DataFrame
    windows: DataFrame
    cells: DataFrame


def read_history(spark, run):
    return HistoryView(spark.read.schema(COVERAGE_SCHEMA).parquet(run + '/coverage'),
                       spark.read.schema(WINDOW_SCHEMA).parquet(run + '/windows'),
                       spark.read.schema(GOLD_SCHEMA).parquet(run + '/cells'))


def merge_density(stream, batch, coverage):
    hot = stream.alias('hot')
    closed = F.broadcast(coverage).alias('closed')
    covered = ((hot.scope_id == closed.scope_id) & (hot.window_start >= closed.start)
               & (hot.window_start < closed.end))
    tail = hot.join(closed, covered, 'left_anti').withColumn('density_source', F.lit('stream'))
    return tail.unionByName(batch.withColumn('density_source', F.lit('batch')))


def uncovered(frame, coverage, timestamp):
    """Keep rows outside the closed batch intervals, so the stream part is not recounted for the whole day.

    `merge_density` drops the covered windows anyway; this filter lets Parquet skip them.
    """
    for row in coverage.collect():
        inside = ((F.col('scope_id') == row['scope_id']) & (F.col(timestamp) >= row['start'])
                  & (F.col(timestamp) < row['end']))
        frame = frame.where(~inside)
    return frame


def stream_start(coverage, scopes, start):
    """Return the time from which stream files must be read for a view that begins at `start`.

    Where a closed batch interval covers `start`, the batch replaces every stream row up to its end.
    Files written before that end hold only such rows, and opening them took most of a publication:
    a day of streaming is about 6,000 small files. A scope without such an interval needs them all.
    """
    ends = [max((row['end'] for row in coverage
                 if row['scope_id'] == scope and row['start'] <= start < row['end']), default=start)
            for scope in scopes]
    return min(ends, default=start)


def view_start(latest, hours):
    return (latest - hours * 3600) // WINDOW_SECONDS * WINDOW_SECONDS


def bounded_rows(frame, limit=DENSITY_ROW_LIMIT):
    rows = frame.limit(limit + 1).collect()
    if len(rows) > limit:
        raise ValueError('Dashboard export exceeds row limit; reduce --hours')
    return [row.asDict() for row in rows]


def newest_rows(frame, limit=MOVEMENT_ROW_LIMIT):
    """Keep the newest movement rows, so busy airspace shortens the lookup instead of blocking publication."""
    rows = [row.asDict() for row in
            frame.orderBy(F.desc("snapshot_time"), "scope_id", "icao24", "time_position").limit(limit + 1).collect()]
    if len(rows) > limit:
        rows = rows[:limit]
        logging.info("Movement trimmed to the newest %d rows, since snapshot_time=%d", limit, rows[-1]["snapshot_time"])
    return sorted(rows, key=lambda row: (row["scope_id"], row["icao24"], row["time_position"]))


def build_view(silver, gold, hours=24, *, history=None, latest=None, map_hours=MAP_HOURS):
    if latest is None:
        latest = silver.agg(F.max('snapshot_time')).first()[0]
    if history is not None:
        batch_latest = history.windows.agg(F.max('last_snapshot')).first()[0]
        if batch_latest is not None:
            latest = batch_latest if latest is None else max(latest, batch_latest)
    if latest is None:
        return dict(generated_at=int(time.time()), latest_snapshot=None, hours=hours, windows=[], cells=[])
    cutoff = view_start(latest, hours)
    observations = silver.where(F.col('snapshot_time') >= cutoff)
    map_cutoff = view_start(latest, min(hours, map_hours))
    cells = gold.where(F.col('window_start') >= map_cutoff)
    if history is not None:
        observations = uncovered(observations, history.coverage, 'snapshot_time')
    windows = regional_windows(observations)
    if history is not None:
        windows = merge_density(windows, history.windows.where(F.col('window_start') >= cutoff), history.coverage)
        cells = merge_density(cells, history.cells.where(F.col('window_start') >= map_cutoff), history.coverage)
    return dict(generated_at=int(time.time()), latest_snapshot=latest, hours=hours, map_hours=min(hours, map_hours),
                windows=bounded_rows(windows.orderBy('scope_id', 'window_start')),
                cells=bounded_rows(cells.orderBy('scope_id', 'window_start', 'cell_lat_min', 'cell_lon_min')))


def latest_completed_run(spark, prefix):
    path = spark._jvm.org.apache.hadoop.fs.Path(prefix)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not filesystem.exists(path):
        return None
    candidates = []
    for item in filesystem.listStatus(path):
        if not item.isDirectory():
            continue
        marker = spark._jvm.org.apache.hadoop.fs.Path(item.getPath(), '_SUCCESS')
        if filesystem.exists(marker):
            candidates.append((filesystem.getFileStatus(marker).getModificationTime(), item.getPath().toString()))
    return max(candidates)[1] if candidates else None


class UncommittedStreamError(OSError):
    """The stream has not committed its first file-sink batch."""


def committed_table(spark, path, schema, since=None):
    metadata = spark._jvm.org.apache.hadoop.fs.Path(path.rstrip('/') + '/_spark_metadata')
    filesystem = metadata.getFileSystem(spark._jsc.hadoopConfiguration())
    if not filesystem.exists(metadata) or not any(
            re.fullmatch(r'\d+(\.compact)?', item.getPath().getName())
            for item in filesystem.listStatus(metadata)):
        raise UncommittedStreamError('Streaming output has not committed a batch yet')
    return read_since(spark, path, schema, since)


def streaming_view(spark, path, schema, has_history, since=None):
    try:
        return committed_table(spark, path, schema, since)
    except UncommittedStreamError:
        if not has_history:
            raise
        return spark.createDataFrame([], schema)


def recent_movement(spark, run, cutoff):
    # The event_date predicate lets Spark skip whole date partitions before reading files.
    first_day = F.to_date(F.timestamp_seconds(F.lit(cutoff)))
    return (spark.read.parquet(run + '/movement')
            .where((F.col('event_date') >= first_day) & (F.col('snapshot_time') >= cutoff))
            .drop('event_date'))


def serving_view(spark, root, analytics_prefix, hours, history_prefix=None):
    history_run = latest_completed_run(spark, history_prefix) if history_prefix else None
    history = read_history(spark, history_run) if history_run else None
    root = root.rstrip('/')

    def stream(name, schema, since):
        return streaming_view(spark, f'{root}/{name}', schema, bool(history_run), since)

    latest = latest_snapshot(lambda since: stream('silver', SILVER_SCHEMA, since))
    start = view_start(latest, hours) if latest is not None else None
    if history is not None and start is not None:
        # The newest files name the scope of the stream; the batch may cover other scopes.
        scopes = [row['scope_id'] for row in stream('silver', SILVER_SCHEMA, latest).select('scope_id').distinct().collect()]
        start = stream_start(history.coverage.collect(), scopes, start)
    view = build_view(stream('silver', SILVER_SCHEMA, start), stream('gold', GOLD_SCHEMA, start),
                      hours, history=history, latest=latest)
    view['history_run'] = history_run
    run = latest_completed_run(spark, analytics_prefix)
    view['analytics_run'] = run
    view['movement'] = []
    if run:
        view['movement'] = newest_rows(recent_movement(spark, run, (view['latest_snapshot'] or 0) - hours * 3600))
    return view
