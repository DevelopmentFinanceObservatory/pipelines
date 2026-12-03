{{ config(severity="warn", meta={"dagster": {"ref": {"name": "int_iati_transactions"}}}) }}
{#-
    Warns without blocking. A code outside the codelist counts as missing and
    the type filter in int_iati_transactions drops it, and the warning surfaces
    a new code. Scoped to the publishers the DFO holds. The ref below makes it
    a check on that model, run each time the model is.
-#}
-- depends_on: {{ ref("int_iati_transactions") }}
select
    _link as transaction_link,
    prefix,
    transactiontype_code
from {{ source("iati", "raw_tables_transaction") }}
where
    prefix in (select prefix from {{ ref("iati_publishers") }})
    and transactiontype_code not in (
        '1', '2', '3', '4', '5', '6', '7', '8', '9', '10', '11', '12', '13'
    )
