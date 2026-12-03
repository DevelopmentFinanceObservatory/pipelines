{{ config(meta={"dagster": {"ref": {"name": "int_iati_transactions"}}}) }}

{#-
    A transaction type is counted once down a hierarchy, so no activity keeps a
    type that an activity anywhere below it keeps. The rule in
    int_iati_transactions looks one level down, so this checks it holds at
    every depth. A descendant keeps a type wherever one below it reports that
    type, so kept types stand in for reported ones.

    BigQuery rejects a recursive CTE inside the subquery dbt wraps a test in, so
    the closure is unrolled to max_depth levels. A pair at the level after that
    means a chain deeper than max_depth or a cycle, and fails too. The edges are
    rebuilt as the model builds them.
-#}
{%- set max_depth = 10 -%}

with activities as (
    select
        prefix,
        iati_identifier,
        activity_link
    from {{ ref("int_iati_activities") }}
),

related_activities as (
    select
        _link_activity as activity_link,
        ref as related_iati_identifier,
        type as relation_type
    from {{ source("iati", "raw_tables_relatedactivity") }}
    where type in ('1', '2')
),

kept_types as (
    select distinct
        activity_link,
        transaction_type_code
    from {{ ref("int_iati_transactions") }}
),

hierarchy_edges as (
    select distinct
        parent_activity_link,
        child_activity_link
    from (
        select
            case
                when related_activities.relation_type = '1'
                    then related.activity_link
                else declaring.activity_link
            end as parent_activity_link,
            case
                when related_activities.relation_type = '1'
                    then declaring.activity_link
                else related.activity_link
            end as child_activity_link
        from related_activities
        inner join activities as declaring
            on related_activities.activity_link = declaring.activity_link
        inner join activities as related
            on
                declaring.prefix = related.prefix
                and related_activities.related_iati_identifier = related.iati_identifier
        where declaring.activity_link != related.activity_link
    ) as declared_edges
),

descendants_1 as (
    select
        parent_activity_link as ancestor_activity_link,
        child_activity_link as descendant_activity_link
    from hierarchy_edges
),

{%- for depth in range(2, max_depth + 2) %}

descendants_{{ depth }} as (
    select distinct
        descendants.ancestor_activity_link,
        hierarchy_edges.child_activity_link as descendant_activity_link
    from descendants_{{ depth - 1 }} as descendants
    inner join hierarchy_edges
        on descendants.descendant_activity_link = hierarchy_edges.parent_activity_link
),
{%- endfor %}

descendants as (
    {%- for depth in range(1, max_depth + 1) %}
    select
        ancestor_activity_link,
        descendant_activity_link
    from descendants_{{ depth }}
    {%- if not loop.last %}
    union all
    {%- endif %}
    {%- endfor %}
),

-- Distinct before the second join, so the plan cannot join the two sides on
-- the type alone.
types_kept_below as (
    select distinct
        descendants.ancestor_activity_link,
        kept_types.transaction_type_code
    from descendants
    inner join kept_types
        on descendants.descendant_activity_link = kept_types.activity_link
)

select
    types_kept_below.ancestor_activity_link,
    types_kept_below.transaction_type_code
from types_kept_below
inner join kept_types
    on
        types_kept_below.ancestor_activity_link = kept_types.activity_link
        and types_kept_below.transaction_type_code = kept_types.transaction_type_code

union all

select
    ancestor_activity_link,
    cast(null as {{ dbt.type_string() }}) as transaction_type_code
from descendants_{{ max_depth + 1 }}
