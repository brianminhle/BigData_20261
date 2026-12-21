-- Mật độ toàn vùng theo giờ UTC từ batch layer. Giờ đầu và cuối có thể chỉ phủ một phần giờ.
select
    scope_id,
    {{ hour_utc('window_start') }} as hour_utc,
    count(*) as observed_windows,
    cast(sum(observations) as bigint) as observations,
    max(distinct_aircraft) as peak_window_aircraft,
    round(avg(distinct_aircraft), 2) as avg_window_aircraft,
    round(100.0 * sum(with_position) / sum(observations), 2) as position_pct,
    round(100.0 * sum(stale_positions) / sum(observations), 2) as stale_pct
from {{ ref('stg_history_windows') }}
group by all
