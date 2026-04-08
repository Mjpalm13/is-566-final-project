{% macro _raw_varchar_clean_expr(expr) %}
iff(
    trim(upper(coalesce({{ expr }}::varchar, ''))) in ('', 'NAN', 'NULL'),
    null,
    trim({{ expr }}::varchar)
)
{% endmacro %}

{% macro try_number_from_raw(col_expr) %}
try_to_number({{ _raw_varchar_clean_expr(col_expr) }})
{% endmacro %}

{% macro try_double_from_raw(col_expr) %}
try_to_double({{ _raw_varchar_clean_expr(col_expr) }})
{% endmacro %}

{% macro try_ts_from_raw(col_expr) %}
try_to_timestamp_ntz({{ _raw_varchar_clean_expr(col_expr) }})
{% endmacro %}
