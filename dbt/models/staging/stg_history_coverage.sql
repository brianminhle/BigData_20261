-- Khoảng [start, end) mà lần chạy history đã đóng đủ cửa sổ cho từng vùng.
select
    scope_id,
    cast("start" as bigint) as coverage_start,
    cast("end" as bigint) as coverage_end,
    {{ utc('"start"') }} as coverage_start_utc,
    {{ utc('"end"') }} as coverage_end_utc
from {{ source('spark_history', 'coverage') }}
