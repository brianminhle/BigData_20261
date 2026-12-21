{#- Mỗi tổ hợp cột chỉ xuất hiện một lần. Không cần package ngoài như dbt_utils. -#}
{% test unique_combination(model, columns) %}
select {{ columns | join(', ') }}, count(*) as rows_per_key
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
