"""Read and reconcile the published Lambda batch view."""

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

from airtraffic.analytics.aircraft_density import COVERAGE_SCHEMA, GOLD_SCHEMA, WINDOW_SCHEMA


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
