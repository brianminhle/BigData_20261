"""Shared defaults for OpenSky jobs."""

import math
from dataclasses import dataclass

STREAM_ROOT = "s3a://airtraffic-states/stream-v2"
ANALYTICS_ROOT = "s3a://airtraffic-states/analytics"
WINDOW_SECONDS = 300
# 24 h of the default 16 x 20 degree box is at most 320 cells x 288 windows = 92,160 rows.
DENSITY_ROW_LIMIT = 100_000
# Movement is served newest first up to this many rows; the full run stays in the lake.
MOVEMENT_ROW_LIMIT = 20_000


@dataclass(frozen=True)
class AnalyticsRun:
    root: str
    output: str
    start: int
    end: int
    gap_seconds: int = 600
    max_speed_mps: float = 400
    baseline_seconds: int = 3600
    shuffle_partitions: int = 4
    insecure: bool = False

    def __post_init__(self):
        if self.start < 0 or self.end <= self.start or self.start % WINDOW_SECONDS or self.end % WINDOW_SECONDS:
            raise ValueError("start/end must form a positive range aligned to 5 minutes")
        if min(self.gap_seconds, self.baseline_seconds, self.shuffle_partitions) <= 0:
            raise ValueError("Thresholds and partition count must be positive")
        if not math.isfinite(self.max_speed_mps) or self.max_speed_mps <= 0:
            raise ValueError("max-speed-mps must be finite and positive")


def recent_run(options, latest, output):
    # Khoảng [start, end) phải chứa cả snapshot nằm đúng đầu cửa sổ.
    end = (latest // WINDOW_SECONDS + 1) * WINDOW_SECONDS
    return AnalyticsRun(
        root=options.root, output=output, start=max(0, end - options.hours * 3600),
        end=end, insecure=options.insecure,
    )
