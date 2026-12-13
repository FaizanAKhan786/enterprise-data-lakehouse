{# Cross-database macros abstracting Postgres vs Snowflake SQL dialects #}

{% macro sum_if(expr, condition) -%}
    {{ return(adapter.dispatch('sum_if', 'enterprise_lakehouse')(expr, condition)) }}
{%- endmacro %}

{% macro default__sum_if(expr, condition) -%}
    sum(case when {{ condition }} then {{ expr }} else 0 end)
{%- endmacro %}

{% macro postgres__sum_if(expr, condition) -%}
    sum({{ expr }}) filter (where {{ condition }})
{%- endmacro %}


{% macro count_if_cond(condition) -%}
    {{ return(adapter.dispatch('count_if_cond', 'enterprise_lakehouse')(condition)) }}
{%- endmacro %}

{% macro default__count_if_cond(condition) -%}
    sum(case when {{ condition }} then 1 else 0 end)
{%- endmacro %}

{% macro postgres__count_if_cond(condition) -%}
    count(*) filter (where {{ condition }})
{%- endmacro %}


{% macro cast_timestamp(expr) -%}
    {{ return(adapter.dispatch('cast_timestamp', 'enterprise_lakehouse')(expr)) }}
{%- endmacro %}

{% macro default__cast_timestamp(expr) -%}
    cast({{ expr }} as timestamp)
{%- endmacro %}

{% macro postgres__cast_timestamp(expr) -%}
    ({{ expr }})::timestamptz
{%- endmacro %}

{% macro snowflake__cast_timestamp(expr) -%}
    ({{ expr }})::timestamp_tz
{%- endmacro %}


{% macro cast_numeric(expr, precision=12, scale=2) -%}
    {{ return(adapter.dispatch('cast_numeric', 'enterprise_lakehouse')(expr, precision, scale)) }}
{%- endmacro %}

{% macro default__cast_numeric(expr, precision=12, scale=2) -%}
    cast({{ expr }} as numeric({{ precision }}, {{ scale }}))
{%- endmacro %}

{% macro snowflake__cast_numeric(expr, precision=12, scale=2) -%}
    cast({{ expr }} as number({{ precision }}, {{ scale }}))
{%- endmacro %}


{% macro date_to_key(expr) -%}
    {{ return(adapter.dispatch('date_to_key', 'enterprise_lakehouse')(expr)) }}
{%- endmacro %}

{% macro default__date_to_key(expr) -%}
    cast(to_char({{ expr }}, 'YYYYMMDD') as integer)
{%- endmacro %}

{% macro snowflake__date_to_key(expr) -%}
    to_number(to_char(({{ expr }})::date, 'YYYYMMDD'))
{%- endmacro %}


{% macro year_month(expr) -%}
    to_char({{ expr }}, 'YYYY-MM')
{%- endmacro %}


{% macro surrogate_key(columns) -%}
    md5({% for col in columns %}coalesce(cast({{ col }} as varchar), ''){% if not loop.last %} || '|' || {% endif %}{% endfor %})
{%- endmacro %}


{% macro iso_day_of_week(expr) -%}
    {{ return(adapter.dispatch('iso_day_of_week', 'enterprise_lakehouse')(expr)) }}
{%- endmacro %}

{% macro postgres__iso_day_of_week(expr) -%}
    extract(isodow from {{ expr }})::integer
{%- endmacro %}

{% macro snowflake__iso_day_of_week(expr) -%}
    dayofweekiso({{ expr }})
{%- endmacro %}

{% macro default__iso_day_of_week(expr) -%}
    extract(isodow from {{ expr }})::integer
{%- endmacro %}


{% macro generate_date_spine(min_date_sql, max_date_sql) -%}
    {{ return(adapter.dispatch('generate_date_spine', 'enterprise_lakehouse')(min_date_sql, max_date_sql)) }}
{%- endmacro %}

{% macro postgres__generate_date_spine(min_date_sql, max_date_sql) -%}
    select
        generate_series(({{ min_date_sql }}), ({{ max_date_sql }}), interval '1 day')::date as date_day
{%- endmacro %}

{% macro snowflake__generate_date_spine(min_date_sql, max_date_sql) -%}
    select
        dateadd(day, seq4(), ({{ min_date_sql }}))::date as date_day
    from table(generator(rowcount => 2500))
    where dateadd(day, seq4(), ({{ min_date_sql }}))::date <= ({{ max_date_sql }})
{%- endmacro %}

{% macro default__generate_date_spine(min_date_sql, max_date_sql) -%}
    select
        generate_series(({{ min_date_sql }}), ({{ max_date_sql }}), interval '1 day')::date as date_day
{%- endmacro %}
