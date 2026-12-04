-- The pieces left out of the published figures because the DAC table has no
-- rate for their currency in the year of their transaction date.
select
    prefix,
    currency,
    year,
    count(*) as piece_count,
    sum(value) as value
from {{ ref("int_iati_transactions_mapped") }}
where value_usd is null
group by prefix, currency, year
