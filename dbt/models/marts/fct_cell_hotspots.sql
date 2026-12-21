-- Ô 1° đông nhất trong cửa sổ recent, kèm số cửa sổ vượt baseline của chính ô đó.
with cells as (
    select
        scope_id,
        cell_lat_min,
        cell_lon_min,
        count(*) as observed_windows,
        round(avg(distinct_aircraft), 2) as avg_aircraft,
        max(distinct_aircraft) as peak_aircraft,
        count(*) filter (where density_zscore >= {{ var('anomaly_zscore') }}) as anomaly_windows,
        max(density_zscore) as max_zscore,
        max(window_start_utc) as last_window_utc
    from {{ ref('stg_recent_density') }}
    group by all
)
select
    *,
    dense_rank() over (partition by scope_id order by avg_aircraft desc) as hotspot_rank
from cells
