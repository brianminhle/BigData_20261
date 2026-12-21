-- Các trạng thái chất lượng trong một giờ phải cộng lại thành 100% (sai số làm tròn 0,1).
select scope_id, hour_utc, sum(share_pct) as total_pct
from {{ ref('fct_quality_hourly') }}
group by scope_id, hour_utc
having sum(observations) > 0 and abs(sum(share_pct) - 100) > 0.1
