-- Tỷ lệ quan sát theo trạng thái chất lượng mỗi giờ, kèm mô tả và mức nghiêm trọng từ seed.
with hourly as (
    select
        scope_id,
        {{ hour_utc('window_start') }} as hour_utc,
        quality_status,
        cast(sum(observations) as bigint) as observations
    from {{ ref('stg_recent_quality') }}
    group by all
)
select
    hourly.scope_id,
    hourly.hour_utc,
    hourly.quality_status,
    status.description,
    status.severity,
    hourly.observations,
    round(100.0 * hourly.observations
          / nullif(sum(hourly.observations) over (partition by hourly.scope_id, hourly.hour_utc), 0), 2) as share_pct
from hourly
left join {{ ref('quality_status') }} as status using (quality_status)
