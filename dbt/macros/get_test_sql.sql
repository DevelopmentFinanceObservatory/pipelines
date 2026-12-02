{% macro duckdb__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    {#- dbt's default, with no rows counted as no failures: a fail_calc such as dbt_utils.equal_rowcount's sum() is null on empty models -#}
    select
      coalesce({{ fail_calc }}, 0) as failures,
      coalesce({{ fail_calc }}, 0) {{ warn_if }} as should_warn,
      coalesce({{ fail_calc }}, 0) {{ error_if }} as should_error
    from (
      {{ main_sql }}
      {{ "limit " ~ limit if limit != none }}
    ) dbt_internal_test
{%- endmacro %}
