-- Batch layer: số máy bay phân biệt theo ô 1° và cửa sổ 5 phút.
select
    scope_id,
    cast(window_start as bigint) as window_start,
    cast(window_end as bigint) as window_end,
    {{ utc('window_start') }} as window_start_utc,
    cast(cell_lat_min as integer) as cell_lat_min,
    cast(cell_lon_min as integer) as cell_lon_min,
    cast(distinct_aircraft as integer) as distinct_aircraft
from {{ source('spark_history', 'cells') }}
