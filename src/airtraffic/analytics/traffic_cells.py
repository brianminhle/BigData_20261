"""Summarize observation activity and directed movements between cells."""

import pandas as pd
from pyspark.sql import Window, functions as F, types as T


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
