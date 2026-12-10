"""Publish canonical summaries for closed windows from verified raw snapshots."""

from pyspark import StorageLevel
from pyspark.sql import functions as F

from airtraffic.analytics.aircraft_density import WINDOW_SECONDS, historical_cells, regional_windows, window_start
from airtraffic.pipelines.state_stream import OBSERVATION_SCHEMA
from airtraffic.processing.archived_states import SNAPSHOT_SCHEMA, decode_snapshot
from airtraffic.storage.spark_files import write_text


def read_snapshots(spark, source):
    decode = F.udf(decode_snapshot, SNAPSHOT_SCHEMA)
    return (spark.read.format('binaryFile').option('pathGlobFilter', '*.json').load(source)
            .select(decode('path', 'content').alias('snapshot')).select('snapshot.*'))


def closed_intervals(snapshots, hours):
    bounds = snapshots.groupBy('scope_id').agg(F.min('snapshot_time').alias('first'),
                                               F.max('snapshot_time').alias('last'))
    return (bounds.select('scope_id', window_start(F.col('first') + WINDOW_SECONDS - 1).alias('first_window'),
                          window_start(F.col('last')).alias('end'))
            .select('scope_id', F.greatest('first_window', F.col('end') - hours * 3600).alias('start'), 'end')
            .where(F.col('start') < F.col('end')))


def run_history(spark, source, output, hours):
    output = output.rstrip('/')
    path = spark._jvm.org.apache.hadoop.fs.Path(output)
    configuration = spark._jsc.hadoopConfiguration()
    if path.getFileSystem(configuration).exists(path):
        raise ValueError('Choose a new history run directory')
    archive = spark._jvm.org.apache.hadoop.fs.Path(source)
    if not archive.getFileSystem(configuration).exists(archive):
        return False
    snapshots = read_snapshots(spark, source).persist(StorageLevel.MEMORY_AND_DISK)
    observations = None
    try:
        coverage = closed_intervals(snapshots, hours)
        if coverage.isEmpty():
            return False
        observations = (snapshots.join(F.broadcast(coverage), 'scope_id')
                        .where((F.col('snapshot_time') >= F.col('start')) & (F.col('snapshot_time') < F.col('end')))
                        .select(F.explode('observations').alias('row'))
                        .select(F.from_json('row', OBSERVATION_SCHEMA + ', inside_scope boolean').alias('observation'))
                        .select('observation.*').dropDuplicates(['observation_id'])
                        .persist(StorageLevel.MEMORY_AND_DISK))
        coverage.write.parquet(output + '/coverage')
        regional_windows(observations).write.parquet(output + '/windows')
        historical_cells(observations).write.parquet(output + '/cells')
        write_text(spark, output + '/_SUCCESS', 'complete\n')
        return True
    finally:
        if observations is not None:
            observations.unpersist()
        snapshots.unpersist()
