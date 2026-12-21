-- Batch layer: tổng hợp toàn vùng theo cửa sổ 5 phút, dựng lại từ snapshot lưu trữ.
select
    scope_id,
    cast(window_start as bigint) as window_start,
    {{ utc('window_start') }} as window_start_utc,
    cast(observations as bigint) as observations,
    cast(distinct_aircraft as bigint) as distinct_aircraft,
    cast(with_position as bigint) as with_position,
    cast(stale_positions as bigint) as stale_positions,
    cast(last_snapshot as bigint) as last_snapshot
from {{ source('spark_history', 'windows') }}
