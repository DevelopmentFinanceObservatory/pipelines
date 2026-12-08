{{ config(meta={"dagster": {"ref": {"name": "int_iati_unified"}}}) }}

{#-
    Each publisher's total for a year matches its converted pieces' to within
    half a cent per observation, the most that rounding each sum to cents, and
    leaving out a sum that rounds to zero, can lose. A narrowing cast before
    the sum, such as to single precision or to whole dollars, fails it. A
    publisher and year whose pieces all sum to zero publishes nothing, so a
    missing side counts as zero.
-#}
with piece_totals as (
    select
        prefix,
        year,
        sum(value_usd) as total
    from {{ ref("int_iati_transactions_mapped") }}
    where value_usd is not null
    group by prefix, year
),

unified_totals as (
    select
        prefix,
        year,
        sum(value) as total,
        count(*) as observation_count
    from {{ ref("int_iati_unified") }}
    group by prefix, year
)

select
    coalesce(piece_totals.prefix, unified_totals.prefix) as prefix,
    coalesce(piece_totals.year, unified_totals.year) as year,
    piece_totals.total as piece_total,
    unified_totals.total as unified_total
from piece_totals
full outer join unified_totals
    on
        piece_totals.prefix = unified_totals.prefix
        and piece_totals.year = unified_totals.year
where
    abs(coalesce(piece_totals.total, 0) - coalesce(unified_totals.total, 0))
    > greatest(coalesce(unified_totals.observation_count, 0), 1) * 0.005
