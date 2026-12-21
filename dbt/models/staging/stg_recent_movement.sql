-- Một dòng là một vị trí đã quan sát của một máy bay, kèm khoảng cách tới vị trí trước.
select
    scope_id,
    icao24,
    observation_id,
    cast(snapshot_time as bigint) as snapshot_time,
    {{ utc('snapshot_time') }} as snapshot_utc,
    time_position,
    latitude,
    longitude,
    previous_time_position,
    elapsed_seconds,
    distance_m,
    observed_speed_mps,
    altitude_change_m,
    observation_gap,
    implausible_speed
from {{ source('spark_recent', 'movement') }}
