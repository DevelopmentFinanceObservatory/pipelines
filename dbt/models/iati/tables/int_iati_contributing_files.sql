with transaction_files as (
    select distinct
        activities.prefix,
        activities.dataset
    from {{ ref("int_iati_transactions_mapped") }} as pieces
    inner join {{ ref("int_iati_transactions") }} as iati_transactions
        on pieces.transaction_link = iati_transactions.transaction_link
    inner join {{ ref("int_iati_activities") }} as activities
        on iati_transactions.activity_link = activities.activity_link
    where pieces.value_usd is not null
)

select
    transaction_files.prefix,
    transaction_files.dataset,
    datasets.source_data_url
from transaction_files
left join {{ ref("stg_iati_bulk_data_datasets") }} as datasets
    on transaction_files.dataset = datasets.dataset
