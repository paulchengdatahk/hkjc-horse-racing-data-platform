{# generate_schema_name: use a model's custom schema exactly as given.
   Without this, dbt builds schema as "<target_schema>_<custom_schema>"
   (which is how staging ended up in "staging_staging" before the fix).
   Staging models set no custom schema -> they land in target.schema (staging).
   Mart models set +schema: mart -> they land in schema "mart". #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
