{#-
  Use the custom schema (silver / gold) exactly as given, instead of dbt's default
  "<target_schema>_<custom_schema>". Environments are isolated by CATALOG (sms_dev / sms_prod),
  so schema names stay identical across environments.
-#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
