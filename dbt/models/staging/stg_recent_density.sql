-- Speed layer: mật độ theo ô 1° và cửa sổ 5 phút, tính từ Gold của Structured Streaming.
select
    scope_id,
    cast(window_start as bigint) as window_start,
    cast(window_end as bigint) as window_end,
    {{ utc('window_start') }} as window_start_utc,
    cast(cell_lat_min as integer) as cell_lat_min,
    cast(cell_lon_min as integer) as cell_lon_min,
    cast(distinct_aircraft as integer) as distinct_aircraft,
    cast(baseline_windows as integer) as baseline_windows,
    baseline_mean,
    baseline_stddev,
    cast(density_rank as integer) as density_rank,
    density_zscore
from {{ source('spark_recent', 'density') }}
