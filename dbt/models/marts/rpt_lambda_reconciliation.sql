-- Đối chiếu speed layer (Gold streaming) với batch layer (dựng lại từ snapshot lưu trữ)
-- theo từng ô và cửa sổ, chỉ trong khoảng thời gian cả hai cùng phủ.
with speed as (
    select scope_id, window_start, cell_lat_min, cell_lon_min, distinct_aircraft
    from {{ ref('stg_recent_density') }}
),
batch as (
    select scope_id, window_start, cell_lat_min, cell_lon_min, distinct_aircraft
    from {{ ref('stg_history_cells') }}
),
overlap as (
    select speed_range.scope_id,
           greatest(speed_range.first_window, batch_range.first_window) as first_window,
           least(speed_range.last_window, batch_range.last_window) as last_window
    from (select scope_id, min(window_start) as first_window, max(window_start) as last_window
          from speed group by scope_id) as speed_range
    join (select scope_id, min(window_start) as first_window, max(window_start) as last_window
          from batch group by scope_id) as batch_range using (scope_id)
),
paired as (
    select
        scope_id,
        window_start,
        speed.distinct_aircraft as speed_aircraft,
        batch.distinct_aircraft as batch_aircraft
    from speed
    full join batch using (scope_id, window_start, cell_lat_min, cell_lon_min)
    join overlap using (scope_id)
    where window_start between overlap.first_window and overlap.last_window
)
select
    scope_id,
    {{ hour_utc('window_start') }} as hour_utc,
    count(*) as cells,
    count(*) filter (where speed_aircraft is not null and batch_aircraft is not null) as cells_in_both,
    count(*) filter (where speed_aircraft = batch_aircraft) as cells_matched,
    count(*) filter (where batch_aircraft is null) as cells_speed_only,
    count(*) filter (where speed_aircraft is null) as cells_batch_only,
    cast(coalesce(sum(speed_aircraft), 0) as bigint) as speed_aircraft_total,
    cast(coalesce(sum(batch_aircraft), 0) as bigint) as batch_aircraft_total,
    cast(sum(abs(coalesce(speed_aircraft, 0) - coalesce(batch_aircraft, 0))) as bigint) as abs_difference,
    round(100.0 * count(*) filter (where speed_aircraft = batch_aircraft) / count(*), 2) as match_pct
from paired
group by all
