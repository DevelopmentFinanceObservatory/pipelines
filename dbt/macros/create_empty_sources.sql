{#- Leaves existing tables alone, since DUCKDB_PATH may hold landed raw tables. -#}
{% macro create_empty_sources() %}
    {%- if target.type != "duckdb" -%}
        {{ exceptions.raise_compiler_error("create_empty_sources runs only on DuckDB, not " ~ target.type) }}
    {%- endif -%}
    {%- for source in graph.sources.values() if source.package_name == project_name -%}
        {%- set relation = api.Relation.create(schema=source.schema, identifier=source.identifier) -%}
        {%- set columns = [] -%}
        {%- for column in source.columns.values() -%}
            {%- do columns.append(adapter.quote(column.name) ~ " " ~ column.data_type) -%}
        {%- endfor -%}
        {%- call statement("create_" ~ source.unique_id) -%}
            create schema if not exists {{ relation.without_identifier() }};
            create table if not exists {{ relation }} ({{ columns | join(", ") }})
        {%- endcall -%}
    {%- endfor -%}
    {%- do adapter.commit() -%}
{% endmacro %}
