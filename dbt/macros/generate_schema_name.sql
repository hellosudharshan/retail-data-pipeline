-- Use the schema names from dbt_project.yml as-is (staging, marts, ...)
-- instead of dbt's default "<target schema>_<custom schema>".
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name if custom_schema_name else target.schema }}
{%- endmacro %}
