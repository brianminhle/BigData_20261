"""Single-writer periodic publisher; partial failures keep the previous view active."""

import argparse
import logging
import signal
from threading import Event

from airtraffic.config import ANALYTICS_ROOT, STREAM_ROOT
from airtraffic.storage.spark import lake_session
from airtraffic.serving.dashboard import serving_view
from airtraffic.storage.mongo import ServingStore, connect_database


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', default=STREAM_ROOT)
    parser.add_argument('--analytics-prefix', default=ANALYTICS_ROOT)
    parser.add_argument('--history-prefix', help='Archive-derived Lambda batch runs')
    parser.add_argument('--hours', type=int, choices=range(1, 169), default=24)
    parser.add_argument('--retain-seconds', type=int, default=600, help='Keep replaced generations this long')
    parser.add_argument('--interval-seconds', type=int, default=120)
    parser.add_argument('--once', action='store_true')
    parser.add_argument('--insecure', action='store_true')
    args = parser.parse_args()
    if args.interval_seconds < 30:
        parser.error('interval-seconds must be at least 30')
    logging.basicConfig(level=logging.INFO)
    stop = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    database = connect_database()
    store = ServingStore(database)
    spark = lake_session('airtraffic-serving-publisher', args.insecure)
    try:
        store.ensure_indexes()
        while not stop.is_set():
            try:
                view = serving_view(spark, args.root, args.analytics_prefix, args.hours, args.history_prefix)
                generation = store.publish(view)
                store.prune(args.retain_seconds)
                logging.info('Published generation=%s windows=%d cells=%d movement=%d',
                             generation, len(view['windows']), len(view['cells']), len(view['movement']))
            except Exception as error:
                # Error type only: database connection errors can contain credentials/addresses.
                logging.error('Serving publication failed (%s); previous generation remains active', type(error).__name__)
                if args.once:
                    raise SystemExit(1) from None
            if args.once:
                break
            stop.wait(args.interval_seconds)
    finally:
        database.client.close()
        spark.stop()


if __name__ == '__main__':
    main()
