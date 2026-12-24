"""Shared defaults for OpenSky jobs."""

import math
from dataclasses import dataclass

STREAM_ROOT = "s3a://airtraffic-states/stream-v3"
ANALYTICS_ROOT = "s3a://airtraffic-states/analytics"
WINDOW_SECONDS = 300
# The world has about 2,300 occupied cells per window (measured 24/12/2026), so the map serves
# the newest hours only: 2 h x 12 windows x 2,300 cells = 55,200 rows. Regional windows keep 24 h.
MAP_HOURS = 2
DENSITY_ROW_LIMIT = 120_000
# Movement is served newest first up to this many rows; the full run stays in the lake.
MOVEMENT_ROW_LIMIT = 60_000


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
        shuffle_partitions=getattr(options, "shuffle_partitions", AnalyticsRun.shuffle_partitions),
    )
