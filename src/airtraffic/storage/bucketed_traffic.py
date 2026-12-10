"""Compare identical cell joins with and without Spark bucket metadata."""

from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F
from airtraffic.storage.spark_files import write_text


def enrich_transitions(edges, activity):
    source = activity.select(F.col('cell').alias('src'), F.col('positions').alias('source_positions'))
    destination = activity.select(F.col('cell').alias('dst'), F.col('positions').alias('destination_positions'))
    return edges.hint('merge').join(source.hint('merge'), 'src').join(destination.hint('merge'), 'dst')


def join_measurement(frame):
    summary = frame.agg(F.count('*').alias('edges'), F.sum('transitions').alias('transitions'),
                        F.sum('source_positions').alias('source_positions'),
                        F.sum('destination_positions').alias('destination_positions'))
    started = perf_counter()
    result = summary.collect()[0].asDict()
    plan = summary._jdf.queryExecution().executedPlan().toString()
    return result, plan, round(perf_counter() - started, 3)


def compare_bucketed_joins(spark, edges, activity, output, buckets):
    suffix = uuid4().hex
    edge_table = f'transitions_{suffix}'
    activity_table = f'activity_{suffix}'
    edge_path, activity_path = output + '/bucketed_transitions', output + '/bucketed_activity'
    try:
        (edges.write.option('path', edge_path).bucketBy(buckets, 'src').sortBy('src')
         .saveAsTable(edge_table, format='parquet'))
        (activity.write.option('path', activity_path).bucketBy(buckets, 'cell').sortBy('cell')
         .saveAsTable(activity_table, format='parquet'))
        bucketed = enrich_transitions(spark.table(edge_table), spark.table(activity_table))
        unbucketed = enrich_transitions(spark.read.parquet(edge_path), spark.read.parquet(activity_path))
        results = {}
        for name, frame in (('unbucketed', unbucketed), ('bucketed', bucketed)):
            summary, plan, duration = join_measurement(frame)
            write_text(spark, f'{output}/{name}-join-plan.txt', plan)
            executed = plan.split('== Initial Plan ==', 1)[0]
            results[name] = {'summary': summary, 'seconds': duration,
                             'sort_merge_joins': executed.count('SortMergeJoin'),
                             'bucketed_scans': executed.count('Bucketed: true'),
                             'hash_shuffles': executed.count('Exchange hashpartitioning')}
        if results['bucketed']['summary'] != results['unbucketed']['summary']:
            raise ValueError('Bucketed and unbucketed traffic joins returned different totals')
        bucketed.write.parquet(output + '/enriched_transitions')
        return results
    finally:
        spark.sql(f'DROP TABLE IF EXISTS {edge_table}')
        spark.sql(f'DROP TABLE IF EXISTS {activity_table}')
