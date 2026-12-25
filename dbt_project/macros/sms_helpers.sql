{#- Keep in sync with sms_encoding()/sms_segments() in src/data_generator/generate_sms_data.py -#}

{% macro sms_encoding(body_col) -%}
    case when octet_length({{ body_col }}) = char_length({{ body_col }}) then 'GSM-7' else 'UCS-2' end
{%- endmacro %}

{% macro sms_segments(body_col) -%}
    cast(
        case
            when octet_length({{ body_col }}) = char_length({{ body_col }})  -- ASCII => GSM-7
                then case when char_length({{ body_col }}) <= 160 then 1 else ceil(char_length({{ body_col }}) / 153.0) end
            else case when char_length({{ body_col }}) <= 70 then 1 else ceil(char_length({{ body_col }}) / 67.0) end
        end as int)
{%- endmacro %}

{# PII: never carry raw phone numbers past bronze. #}
{% macro mask_phone(col) -%}
    concat(repeat('*', greatest(length({{ col }}) - 4, 0)), right({{ col }}, 4))
{%- endmacro %}
