-- Chuyển động quan sát được theo giờ. Thống kê tốc độ bỏ các đoạn có tốc độ phi lý.
select
    scope_id,
    {{ hour_utc('snapshot_time') }} as hour_utc,
    count(*) as positions,
    count(distinct icao24) as aircraft,
    count(previous_time_position) as segments,
    count(*) filter (where observation_gap) as gaps,
    count(*) filter (where implausible_speed) as implausible_segments,
    round(100.0 * count(*) filter (where implausible_speed) / nullif(count(previous_time_position), 0), 3)
        as implausible_pct,
    round(median(observed_speed_mps) filter (where not implausible_speed), 1) as median_speed_mps,
    round(quantile_cont(observed_speed_mps, 0.95) filter (where not implausible_speed), 1) as p95_speed_mps,
    round(sum(distance_m) filter (where not implausible_speed) / 1000.0, 1) as distance_km
from {{ ref('stg_recent_movement') }}
group by all
