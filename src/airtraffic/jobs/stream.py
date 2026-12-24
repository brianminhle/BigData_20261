"""Run one Spark state-vector stage; credentials are supplied through environment."""

import argparse
from dataclasses import astuple
import json
import os
import signal

from airtraffic.ingestion.opensky import BoundingBox
from airtraffic.processing.streaming import start_stage
from airtraffic.storage.spark import lake_session


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage', choices=['archive', 'dedup', 'windows', 'updates', 'all', 'rebuild'], required=True)
    parser.add_argument('--output', required=True, help='Dedicated output root; never share across topics or configurations')
    parser.add_argument('--bronze-source', help='Committed Bronze path for --stage rebuild')
    parser.add_argument('--bootstrap-servers', default=os.getenv('AIRTRAFFIC_KAFKA_BOOTSTRAP_SERVERS', 'localhost:19093'))
    parser.add_argument('--topic', default=os.getenv('AIRTRAFFIC_STATES_TOPIC', 'airtraffic.states.opensky.v2'))
    parser.add_argument('--bbox', nargs=4, type=float, default=list(astuple(BoundingBox())))
    parser.add_argument('--watermark', choices=['5 minutes', '10 minutes', '30 minutes'], default='10 minutes')
    parser.add_argument('--available-now', action='store_true')
    parser.add_argument('--insecure', action='store_true')
    args = parser.parse_args()
    if args.stage == 'rebuild':
        if not args.bronze_source:
            parser.error('--stage rebuild requires --bronze-source and a separate --output')
        args.bronze_source = args.bronze_source.rstrip('/')
        args.available_now = True
    elif args.bronze_source:
        parser.error('--bronze-source is only supported by --stage rebuild')
    args.box = BoundingBox(*args.bbox)
    use_minio = any(path.startswith("s3a://") for path in (args.output, args.bronze_source or ""))
    with lake_session(f"airtraffic-states-{args.stage}", args.insecure, use_minio=use_minio) as spark:
        stages = {'all': ['archive', 'dedup', 'windows'], 'rebuild': ['dedup', 'windows']}.get(args.stage, [args.stage])
        queries = []

        def stop_queries(*_):
            for query in queries:
                query.stop()

        for signum in (signal.SIGINT, signal.SIGTERM):
            signal.signal(signum, stop_queries)
        for stage in stages:
            stage_args = argparse.Namespace(**vars(args))
            stage_args.stage = stage
            query = start_stage(spark, stage_args)
            queries.append(query)
            if args.available_now:
                query.awaitTermination()
        if not args.available_now:
            reported = {}
            while not spark.streams.awaitAnyTermination(30):
                for stage, query in zip(stages, queries):
                    progress = query.lastProgress
                    if progress and reported.get(stage) != progress['batchId']:
                        reported[stage] = progress['batchId']
                        print(json.dumps({'stage': stage, 'batch_id': progress['batchId'],
                                          'input_rows': progress['numInputRows'],
                                          'event_time': progress.get('eventTime', {}),
                                          'state': progress.get('stateOperators', [])}), flush=True)


if __name__ == '__main__':
    main()
