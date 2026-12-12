"""Produce Spark milestone analyses from a fixed interval of Silver and Gold."""

import json

from pyspark.sql import functions as F

from airtraffic.analytics.advanced import (
    cell_activity, cell_transitions, compare_bucketed_joins, forecast_examples,
    located_segments, reliable_speeds, train_forecast, write_graph_metrics,
)
from airtraffic.analytics.density import GOLD_SCHEMA
from airtraffic.analytics.movement import movement_segments
from airtraffic.processing.states import SILVER_SCHEMA
from airtraffic.storage.spark import read_since, write_text


def run_milestone(spark, args):
    root, output = args.root.rstrip('/'), args.output.rstrip('/')
    path = spark._jvm.org.apache.hadoop.fs.Path(output)
    filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        raise ValueError('Output already exists; choose a new run directory')
    filesystem.mkdirs(path)

    silver = read_since(spark, root + '/silver', SILVER_SCHEMA, args.start).where(
        (F.col('snapshot_time') >= args.start) & (F.col('snapshot_time') < args.end)
    )
    gold = read_since(spark, root + '/gold', GOLD_SCHEMA, args.start).where(
        (F.col('window_start') >= args.start) & (F.col('window_start') < args.end)
    )
    located = located_segments(movement_segments(silver, args.gap_seconds, args.max_speed_mps)).persist()
    edges = cell_transitions(located).persist()
    activity = cell_activity(located).persist()
    try:
        cells = activity.count()
        if not cells:
            raise ValueError('No valid tracked positions in the selected interval')
        reliable_speeds(located).write.parquet(output + '/cell_speeds')
        joins = compare_bucketed_joins(spark, edges, activity, output, args.shuffle_partitions)
        edge_count = joins['bucketed']['summary']['edges']
        report = {'start': args.start, 'end': args.end, 'buckets': args.shuffle_partitions,
                  'positions': located.count(), 'cells': cells, 'edges': edge_count, 'joins': joins,
                  'graph': 'insufficient_transitions'}
        if edge_count:
            write_graph_metrics(activity, edges, output + '/cell_graph')
            report['graph'] = 'evaluated'
        report['forecast'] = train_forecast(forecast_examples(gold), output)
        write_text(spark, output + '/report.json', json.dumps(report, indent=2))
        write_text(spark, output + '/_SUCCESS', 'complete\n')
        return report
    finally:
        for frame in (activity, edges, located):
            frame.unpersist()
