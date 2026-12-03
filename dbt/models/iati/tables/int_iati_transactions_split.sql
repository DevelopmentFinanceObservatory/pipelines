-- Each transaction's value split across its sectors and its recipients. A
-- transaction with no sector or no recipient keeps its value whole on that side,
-- so the pieces add back to it.
with transactions as (
    select
        transaction_link,
        activity_link,
        prefix,
        iati_identifier,
        reporting_org_ref,
        transaction_type_code,
        transaction_date,
        value,
        currency,
        value_date,
        flow_type_code,
        finance_type_code,
        aid_type_code,
        provider_org_ref,
        provider_org_has_narrative,
        recipient_country_code,
        case
            when recipient_country_code is null and coalesce(recipient_region_vocabulary, '1') = '1'
                then recipient_region_code
        end as own_region_code,
        -- A transaction naming no recipient takes its activity's.
        case
            when recipient_country_code is null and recipient_region_code is null
                then activity_link
        end as recipient_activity_link
    from {{ ref("int_iati_transactions") }}
),

-- Other publishers' percentages do not all parse, so each cast is guarded by the
-- activity being a chosen one, whatever order the engine evaluates the casts in.
chosen_activities as (
    select activity_link
    from {{ ref("int_iati_activities") }}
),

-- Vocabulary 1 is the OECD DAC 5-digit purpose codes, and 2 the 3-digit sectors.
-- A blank vocabulary means 1.
own_sectors as (
    select
        _link_transaction as transaction_link,
        coalesce(nullif(vocabulary, ''), '1') as sector_vocabulary,
        nullif(code, '') as sector_code
    from {{ source("iati", "raw_tables_transaction_sector") }}
    where coalesce(nullif(vocabulary, ''), '1') in ('1', '2')
),

activity_sectors as (
    select
        _link_activity as activity_link,
        coalesce(nullif(vocabulary, ''), '1') as sector_vocabulary,
        nullif(code, '') as sector_code,
        coalesce(
            case
                when
                    _link_activity in (
                        select chosen_activities.activity_link from chosen_activities
                    )
                    then cast(nullif(percentage, '') as {{ dbt.type_float() }})
            end,
            100
        ) as percentage
    from {{ source("iati", "raw_tables_sector") }}
    where coalesce(nullif(vocabulary, ''), '1') in ('1', '2')
),

activity_countries as (
    select
        _link_activity as activity_link,
        nullif(code, '') as recipient_country_code,
        coalesce(
            case
                when
                    _link_activity in (
                        select chosen_activities.activity_link from chosen_activities
                    )
                    then cast(nullif(percentage, '') as {{ dbt.type_float() }})
            end,
            100
        ) as percentage
    from {{ source("iati", "raw_tables_recipientcountry") }}
),

-- Vocabulary 1 is the OECD DAC regions, and a blank means it too.
activity_regions as (
    select
        _link_activity as activity_link,
        nullif(code, '') as recipient_region_code,
        coalesce(
            case
                when
                    _link_activity in (
                        select chosen_activities.activity_link from chosen_activities
                    )
                    then cast(nullif(percentage, '') as {{ dbt.type_float() }})
            end,
            100
        ) as percentage
    from {{ source("iati", "raw_tables_recipientregion") }}
    where coalesce(nullif(vocabulary, ''), '1') = '1'
),

-- A transaction's sectors in vocabulary 1, else 2. A transaction gives one sector
-- per vocabulary, so several in the chosen one leave it with no sector, and it
-- does not fall back to its activity's.
transaction_sectors as (
    select
        transaction_link,
        case
            when count(distinct sector_code) = 1 then min(sector_vocabulary)
        end as sector_vocabulary,
        case when count(distinct sector_code) = 1 then min(sector_code) end as sector_code
    from (
        select
            transaction_link,
            sector_vocabulary,
            sector_code,
            min(sector_vocabulary) over (partition by transaction_link) as chosen_vocabulary
        from own_sectors
    ) as own_sectors_with_chosen_vocabulary
    where sector_vocabulary = chosen_vocabulary
    group by transaction_link
),

-- An activity's sectors in vocabulary 1, else 2, each a share of the total of
-- their percentages. A 0% row is no sector and does not decide the vocabulary.
-- Rows repeating a sector add together.
activity_sector_shares as (
    select
        activity_link,
        sector_vocabulary,
        sector_code,
        sum(percentage)
        / nullif(sum(sum(percentage)) over (partition by activity_link), 0) as sector_share
    from (
        select
            activity_link,
            sector_vocabulary,
            sector_code,
            percentage,
            min(sector_vocabulary) over (partition by activity_link) as chosen_vocabulary
        from activity_sectors
        where percentage != 0
    ) as activity_sectors_with_chosen_vocabulary
    where sector_vocabulary = chosen_vocabulary
    group by activity_link, sector_vocabulary, sector_code
),

-- An activity's countries and regions together, each a share of the total of
-- their percentages. Rows repeating a recipient add together.
activity_recipient_shares as (
    select
        activity_link,
        recipient_country_code,
        recipient_region_code,
        sum(percentage)
        / nullif(sum(sum(percentage)) over (partition by activity_link), 0) as recipient_share
    from (
        select
            activity_link,
            recipient_country_code,
            cast(null as {{ dbt.type_string() }}) as recipient_region_code,
            percentage
        from activity_countries
        where percentage != 0
        union all
        select
            activity_link,
            cast(null as {{ dbt.type_string() }}) as recipient_country_code,
            recipient_region_code,
            percentage
        from activity_regions
        where percentage != 0
    ) as recipients
    group by activity_link, recipient_country_code, recipient_region_code
)

-- With no row on a side, the whole value goes to a piece with nulls on that side.
-- The activity joins are on equalities alone, which DuckDB runs as hash joins.
select
    transactions.transaction_link,
    transactions.activity_link,
    transactions.prefix,
    transactions.iati_identifier,
    transactions.reporting_org_ref,
    transactions.transaction_type_code,
    transactions.transaction_date,
    transactions.currency,
    transactions.value_date,
    transactions.flow_type_code,
    transactions.finance_type_code,
    transactions.aid_type_code,
    transactions.provider_org_ref,
    transactions.provider_org_has_narrative,
    transactions.value
    * coalesce(activity_sector_shares.sector_share, 1)
    * coalesce(activity_recipient_shares.recipient_share, 1) as value,
    coalesce(
        transaction_sectors.sector_vocabulary, activity_sector_shares.sector_vocabulary
    ) as sector_vocabulary,
    coalesce(transaction_sectors.sector_code, activity_sector_shares.sector_code) as sector_code,
    coalesce(
        transactions.recipient_country_code, activity_recipient_shares.recipient_country_code
    ) as recipient_country_code,
    coalesce(
        transactions.own_region_code, activity_recipient_shares.recipient_region_code
    ) as recipient_region_code
from transactions
left join transaction_sectors
    on transactions.transaction_link = transaction_sectors.transaction_link
left join activity_sector_shares
    on
        case when transaction_sectors.transaction_link is null then transactions.activity_link end
        = activity_sector_shares.activity_link
left join activity_recipient_shares
    on transactions.recipient_activity_link = activity_recipient_shares.activity_link
