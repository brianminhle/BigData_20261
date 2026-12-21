-- Run rỗng (Spark lỗi nửa chừng hoặc chọn nhầm thư mục) phải làm build thất bại.
{% set marts = ['fct_hourly_density', 'fct_cell_hotspots', 'fct_quality_hourly',
                'fct_movement_hourly', 'rpt_lambda_reconciliation'] %}
{% for mart in marts %}
select '{{ mart }}' as empty_mart
where not exists (select 1 from {{ ref(mart) }})
{% if not loop.last %}union all{% endif %}
{% endfor %}
