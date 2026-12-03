{{ config(meta={"dagster": {"ref": {"name": "int_iati_transactions_split"}}}) }}

{#-
    Each transaction's pieces add back to its value, so splitting it neither
    loses nor repeats any of it. A transaction with no pieces, or whose pieces
    have no value, fails too. Shares sum to 1, so floating-point error stays far inside the relative tolerance,
    and a zero value must add back exactly.
-#}
with pieces as (
    select
        transaction_link,
        sum(value) as value,
        count(*) as piece_count
    from {{ ref("int_iati_transactions_split") }}
    group by transaction_link
)

select
    transactions.transaction_link,
    transactions.value,
    pieces.value as pieces_value
from {{ ref("int_iati_transactions") }} as transactions
left join pieces
    on transactions.transaction_link = pieces.transaction_link
where
    pieces.piece_count is null
    or (pieces.value is null and transactions.value is not null)
    or abs(pieces.value - transactions.value) > 1e-9 * abs(transactions.value)
