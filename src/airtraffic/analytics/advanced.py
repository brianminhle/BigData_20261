"""Cell transitions, bucketed joins and density forecasts."""

from time import perf_counter
from uuid import uuid4

import pandas as pd
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import Window, functions as F, types as T

from airtraffic.config import WINDOW_SECONDS
from airtraffic.storage.spark import write_text


@F.pandas_udf(T.DoubleType())
def duration_weighted_speed(distance_m: pd.Series, elapsed_seconds: pd.Series) -> float:
    # Use distances from reliable segments, weighted by their observed duration.
    valid = distance_m.notna() & elapsed_seconds.notna() & (elapsed_seconds > 0)
    if not valid.any():
        return None
    return float(distance_m[valid].sum() / elapsed_seconds[valid].sum())


def located_segments(segments):
    return segments.withColumn('cell', F.concat_ws(':', 'scope_id', F.floor('latitude'), F.floor('longitude')))


def cell_activity(located):
    return located.groupBy('cell').agg(F.count('*').alias('positions'))


def reliable_speeds(located):
    reliable = located.where(~F.col('observation_gap') & ~F.col('implausible_speed'))
    return reliable.groupBy('cell').agg(duration_weighted_speed('distance_m', 'elapsed_seconds').alias('speed_mps'))


def cell_transitions(located):
    track = Window.partitionBy('scope_id', 'icao24').orderBy('time_position')
    return (located.select(F.lag('cell').over(track).alias('src'), F.col('cell').alias('dst'),
                           'observation_gap', 'implausible_speed')
            .where((F.col('src') != F.col('dst')) & ~F.col('observation_gap') & ~F.col('implausible_speed'))
            .groupBy('src', 'dst').agg(F.count('*').alias('transitions')))


def write_graph_metrics(activity, edges, output):
    from graphframes import GraphFrame

    vertices = activity.select(F.col('cell').alias('id'))
    graph = GraphFrame(vertices, edges)
    ranked = graph.pageRank(resetProbability=0.15, maxIter=5)
    try:
        metrics = ranked.vertices.join(graph.degrees, 'id', 'left').fillna({'degree': 0})
        metrics.write.parquet(output)
    finally:
        ranked.unpersist()


def forecast_examples(gold):
    window = Window.partitionBy('scope_id', 'cell_lat_min', 'cell_lon_min').orderBy('window_start')
    adjacent = (gold.withColumn('previous_time', F.lag('window_start').over(window))
                .withColumn('target_time', F.lead('window_start').over(window))
                .withColumn('previous_aircraft', F.lag('distinct_aircraft').over(window))
                .withColumn('target_aircraft', F.lead('distinct_aircraft').over(window)))
    complete = adjacent.where((F.col('previous_time') == F.col('window_start') - WINDOW_SECONDS)
                              & (F.col('target_time') == F.col('window_start') + WINDOW_SECONDS))
    return VectorAssembler(inputCols=['previous_aircraft', 'distinct_aircraft'], outputCol='features').transform(complete)


def train_forecast(examples, output):
    times = examples.select('target_time').distinct().approxQuantile('target_time', [0.8], 0.0)
    if not times:
        return {'status': 'insufficient_consecutive_windows'}
    cutoff = int(times[0])
    training = examples.where(F.col('target_time') < cutoff)
    testing = examples.where(F.col('target_time') >= cutoff)
    train_rows, test_rows = training.count(), testing.count()
    report = {'status': 'insufficient_train_or_test_rows', 'cutoff': cutoff,
              'training_rows': train_rows, 'test_rows': test_rows}
    if train_rows < 8 or test_rows < 2:
        return report

    model = LinearRegression(labelCol='target_aircraft', regParam=0.1).fit(training)
    predictions = model.transform(testing).withColumn('prediction', F.greatest(F.lit(0.0), F.col('prediction')))
    scores = predictions.agg(
        F.sqrt(F.avg(F.pow(F.col('target_aircraft') - F.col('prediction'), 2))).alias('rmse'),
        F.sqrt(F.avg(F.pow(F.col('target_aircraft') - F.col('distinct_aircraft'), 2))).alias('baseline_rmse')
    ).first()
    predictions.select('scope_id', 'cell_lat_min', 'cell_lon_min', 'target_time',
                       'target_aircraft', 'distinct_aircraft', 'prediction').write.parquet(output + '/density_predictions')
    model.write().save(output + '/density_model')
    return {**report, **scores.asDict(), 'status': 'evaluated'}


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
