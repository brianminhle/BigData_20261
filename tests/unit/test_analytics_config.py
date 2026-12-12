from argparse import Namespace
import io
import unittest
from unittest.mock import patch
from contextlib import redirect_stderr
from airtraffic.config import recent_run
from airtraffic.jobs.batch import main, parse_args


class AnalyticsConfigTests(unittest.TestCase):
    def test_run_requires_aligned_bounds_and_valid_thresholds(self):
        base = ['--output','/tmp/run','--start','0','--end','300']
        args, milestone = parse_args(base)
        self.assertEqual(args.gap_seconds, 600)
        self.assertFalse(milestone)
        self.assertEqual(parse_args(base + ['--milestone']), (args, True))
        for option in (['--start','1'], ['--end','0'], ['--max-speed-mps','nan'],
                       ['--gap-seconds','0'], ['--shuffle-partitions','0']):
            with self.subTest(option=option), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parse_args(base + option)

    def test_recent_run_matches_cli_at_window_boundaries(self):
        options = Namespace(root="lake", hours=1, insecure=True)
        for latest, start, end in [(0, 0, 300), (3599, 0, 3600), (3600, 300, 3900)]:
            with self.subTest(latest=latest):
                cli, _ = parse_args([
                    "--root", "lake", "--output", "run", "--insecure",
                    "--start", str(start), "--end", str(end),
                ])
                self.assertEqual(recent_run(options, latest, "run"), cli)

    @patch("airtraffic.jobs.batch.run_recent")
    def test_recent_cronjob_arguments(self, run_recent):
        main(["recent", "--root", "lake", "--output-prefix", "reports", "--insecure"])
        options, = run_recent.call_args.args
        self.assertEqual((options.root, options.output_prefix), ("lake", "reports"))
        self.assertEqual((options.hours, options.interval_seconds), (24, 0))
        self.assertTrue(options.insecure)
