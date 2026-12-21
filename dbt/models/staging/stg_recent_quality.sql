-- Số quan sát theo trạng thái chất lượng, dạng dài (một dòng một trạng thái mỗi cửa sổ).
select
    scope_id,
    cast(window_start as bigint) as window_start,
    {{ utc('window_start') }} as window_start_utc,
    quality_status,
    cast(observations as bigint) as observations
from {{ source('spark_recent', 'quality_long') }}
