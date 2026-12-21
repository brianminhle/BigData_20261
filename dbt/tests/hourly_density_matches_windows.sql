-- Tổng theo giờ phải khớp tổng các cửa sổ nguồn: mart không làm mất hay nhân đôi dòng.
with source as (
    select count(*) as windows, sum(observations) as observations, max(distinct_aircraft) as peak
    from {{ ref('stg_history_windows') }}
),
mart as (
    select sum(observed_windows) as windows, sum(observations) as observations,
           max(peak_window_aircraft) as peak
    from {{ ref('fct_hourly_density') }}
)
select source.*, mart.windows as mart_windows, mart.observations as mart_observations, mart.peak as mart_peak
from source cross join mart
where source.windows is distinct from mart.windows
   or source.observations is distinct from mart.observations
   or source.peak is distinct from mart.peak
