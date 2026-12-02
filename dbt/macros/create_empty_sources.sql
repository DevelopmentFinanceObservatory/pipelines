{#
    Creates each of the project's source tables with no rows, taking its columns
    and types from sources.yml, so that every model can build with `--empty` in CI.
    A table that already exists is left as it is, since the default DUCKDB_PATH
    holds a developer's landed raw tables.
#}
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
