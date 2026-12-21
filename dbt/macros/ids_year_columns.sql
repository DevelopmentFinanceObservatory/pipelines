{% macro ids_year_columns() -%}
    {#-
        The names of the raw IDS table's year columns, one per year and named for it.
        Unit tests override it, since their inputs have no table to read the columns
        from. With no raw table, as when linting, the names are the year columns
        sources.yml declares.
    -#}
    {%- set relation = source("world_bank_ids", "raw_ids") -%}
    {%- set names = adapter.get_columns_in_relation(relation) | map(attribute="name") | list -%}
    {%- if not names and execute -%}
        {%- set declared = graph.sources.get("source." ~ project_name ~ ".world_bank_ids.raw_ids") -%}
        {%- set names = declared.columns.keys() | list if declared else [] -%}
    {%- endif -%}
    {%- set year_columns = [] -%}
    {%- for name in names -%}
        {%- if name | length == 4 and name.isdigit() -%}
            {%- do year_columns.append(name) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- do return(year_columns) -%}
{%- endmacro %}
