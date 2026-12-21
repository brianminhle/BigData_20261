-- Cửa sổ batch phải căn 5 phút, có số đếm hợp lệ và nằm trong coverage của chính run đó.
select windows.*
from {{ ref('stg_history_windows') }} as windows
left join {{ ref('stg_history_coverage') }} as coverage using (scope_id)
where windows.scope_id is null
   or windows.window_start % 300 <> 0
   or windows.with_position not between 0 and windows.observations
   or windows.stale_positions not between 0 and windows.observations
   or windows.distinct_aircraft not between 0 and windows.observations
   or coverage.scope_id is null
   or windows.window_start < coverage.coverage_start
   or windows.window_start >= coverage.coverage_end
