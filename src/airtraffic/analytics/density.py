"""Window keys and summaries shared by Lambda batch and serving."""

from pyspark.sql import Window, functions as F

from airtraffic.config import WINDOW_SECONDS

GOLD_SCHEMA = ('scope_id string, window_start long, window_end long, '
               'cell_lat_min long, cell_lon_min long, distinct_aircraft int')
WINDOW_SCHEMA = ('scope_id string, window_start long, observations long, distinct_aircraft long, '
                 'with_position long, stale_positions long, last_snapshot long')
COVERAGE_SCHEMA = 'scope_id string, start long, end long'


def window_start(timestamp):
    return (F.floor(timestamp / WINDOW_SECONDS) * WINDOW_SECONDS).cast('long')


def valid_aircraft():
    return ~F.array_contains('quality_flags', 'invalid_icao24')


def regional_windows(observations):
    return (observations.groupBy('scope_id', window_start(F.col('snapshot_time')).alias('window_start'))
            .agg(F.count('*').alias('observations'),
                 F.countDistinct(F.when(valid_aircraft(), F.col('icao24'))).alias('distinct_aircraft'),
                 F.sum(F.col('has_position').cast('long')).alias('with_position'),
                 F.sum(F.array_contains('quality_flags', 'stale_position').cast('long')).alias('stale_positions'),
                 F.max('snapshot_time').alias('last_snapshot')))


def historical_cells(observations):
    return (observations.where('inside_scope').where(valid_aircraft())
            .groupBy('scope_id', window_start(F.col('snapshot_time')).alias('window_start'),
                     F.floor('latitude').alias('cell_lat_min'), F.floor('longitude').alias('cell_lon_min'))
            .agg(F.countDistinct('icao24').cast('int').alias('distinct_aircraft'))
            .withColumn('window_end', F.col('window_start') + WINDOW_SECONDS))


def density_statistics(gold, baseline_seconds=3600):
    history = Window.partitionBy('scope_id', 'cell_lat_min', 'cell_lon_min').orderBy('window_start').rangeBetween(-baseline_seconds, -1)
    ranking = Window.partitionBy('scope_id', 'window_start').orderBy(F.col('distinct_aircraft').desc())
    return (gold.withColumn('baseline_windows', F.count('*').over(history))
            .withColumn('baseline_mean', F.avg('distinct_aircraft').over(history))
            .withColumn('baseline_stddev', F.stddev_samp('distinct_aircraft').over(history))
            .withColumn('density_rank', F.dense_rank().over(ranking))
            .withColumn('density_zscore', F.when((F.col('baseline_windows') >= 3) & (F.col('baseline_stddev') > 0),
                        (F.col('distinct_aircraft') - F.col('baseline_mean')) / F.col('baseline_stddev'))))
