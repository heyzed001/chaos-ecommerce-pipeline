{% macro record_value(field) -%}
  {% if target.type == 'duckdb' %}
    json_extract_string(_record, '$.{{ field }}')
  {% else %}
    _record:{{ field }}
  {% endif %}
{%- endmacro %}

{% macro customer_key_timestamp() -%}
  {% if target.type == 'duckdb' %}
    {{ return("strftime(valid_from, '%Y-%m-%d %H:%M:%S.%f')") }}
  {% else %}
    {{ return("to_char(valid_from, 'YYYY-MM-DD HH24:MI:SS.FF9')") }}
  {% endif %}
{%- endmacro %}
