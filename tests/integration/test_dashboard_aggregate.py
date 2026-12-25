"""Verify cross-cell distinct counts against actual Spark aggregation."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from airtraffic.serving.dashboard import build_view, stream_start, uncovered

spark = SparkSession.builder.master('local[1]').appName('dashboard-aggregation-test').getOrCreate()
spark.sparkContext.setLogLevel('ERROR')
try:
    silver = spark.createDataFrame([
        ('a', 310, 'abc123', True, []),
        ('a', 320, 'abc123', True, ['stale_position']),
        ('a', 340, 'bad', False, ['invalid_icao24']),
        ('b', 320, 'def456', False, [])
    ], 'scope_id string, snapshot_time long, icao24 string, has_position boolean, quality_flags array<string>')
    gold = spark.createDataFrame([
        ('a', 300, 600, 20, 105, 1), ('a', 300, 600, 21, 105, 1)
    ], 'scope_id string, window_start long, window_end long, cell_lat_min long, cell_lon_min long, distinct_aircraft int')
    result = build_view(silver, gold)
    row = next(row for row in result['windows'] if row['scope_id'] == 'a')
    assert row['distinct_aircraft'] == 1, row
    assert row['observations'] == 3 and row['with_position'] == 2 and row['stale_positions'] == 1, row
    assert len(result['cells']) == 2
    assert build_view(silver.where('false'), gold)['latest_snapshot'] is None
    # With a batch run, only windows outside its interval are recounted from Silver.
    coverage = spark.createDataFrame([('a', 300, 600)], 'scope_id string, start long, end long')
    kept = uncovered(silver.unionByName(silver.withColumn('snapshot_time', F.col('snapshot_time') + 300)), coverage, 'snapshot_time')
    assert sorted((r.scope_id, r.snapshot_time) for r in kept.collect()) == [
        ('a', 610), ('a', 620), ('a', 640), ('b', 320), ('b', 620)]
    # Stream files are skipped up to the end of the batch only when it covers the start of the view.
    closed = [dict(scope_id='a', start=300, end=900), dict(scope_id='b', start=600, end=1200)]
    assert stream_start(closed, ['a'], 300) == 900
    assert stream_start(closed, ['a'], 0) == 0  # batch starts after the view
    assert stream_start(closed, ['a'], 900) == 900  # batch ended before the view
    assert stream_start(closed, ['b'], 600) == 1200
    assert stream_start(closed, ['a', 'b'], 600) == 900  # the earliest end of all scopes
    assert stream_start(closed, ['a', 'new'], 600) == 600  # a scope the batch does not know
    assert stream_start([], ['a'], 300) == 300 and stream_start(closed, [], 300) == 300
    # The map keeps fewer hours than the regional windows.
    later = silver.withColumn('snapshot_time', F.col('snapshot_time') + 4 * 3600)
    short = build_view(silver.unionByName(later), gold, map_hours=2)
    assert len(short['windows']) == 4 and short['cells'] == [], short
    print('DASHBOARD_AGGREGATION_PASS')
finally:
    spark.stop()
