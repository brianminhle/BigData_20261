{#- Chặn lần chạy khi chưa chọn run Spark hoặc run nằm ngoài bucket dữ liệu gốc. -#}
{% macro check_spark_runs() %}
    {% if execute %}
        {% for name in ['recent_run', 'history_run'] %}
            {% set run = var(name) | trim %}
            {% if not run %}
                {{ exceptions.raise_compiler_error(
                    "Thiếu biến '" ~ name ~ "'. Chạy scripts/latest_runs.py hoặc truyền --vars.") }}
            {% endif %}
            {% if not modules.re.match('^s3://airtraffic-states/(analytics/recent|history/history)-[0-9a-f]{32}$', run) %}
                {{ exceptions.raise_compiler_error(name ~ " không phải thư mục run Spark hợp lệ: " ~ run) }}
            {% endif %}
        {% endfor %}
    {% endif %}
    select 1
{% endmacro %}

{#- Unix seconds -> TIMESTAMP không múi giờ, hiểu là UTC. -#}
{% macro utc(seconds) -%}
    make_timestamp(cast({{ seconds }} as bigint) * 1000000)
{%- endmacro %}

{% macro hour_utc(seconds) -%}
    {{ utc(seconds ~ ' - ' ~ seconds ~ ' % 3600') }}
{%- endmacro %}
