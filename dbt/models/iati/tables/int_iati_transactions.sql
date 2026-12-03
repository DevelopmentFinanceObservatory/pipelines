-- Outgoing commitments, disbursements, expenditure, reimbursements, purchases of
-- equity and credit guarantees (types 2, 3, 4, 7, 8 and 10), dated from 2021 up to
-- the day of the data dump.
with publishers as (
    select prefix
    from {{ ref("iati_publishers") }}
),

activities as (
    select
        prefix,
        iati_identifier,
        activity_link,
        reporting_org_ref,
        default_currency,
        default_flow_type_code,
        default_finance_type_code,
        default_aid_type_code
    from {{ ref("int_iati_activities") }}
),

-- Other publishers' dates and values do not all parse, so each cast is guarded
-- by the publisher, whatever order the engine evaluates the filter and the casts in.
transactions as (
    select
        _link as transaction_link,
        _link_activity as activity_link,
        transactiontype_code as transaction_type_code,
        case
            when prefix in (select publishers.prefix from publishers)
                then cast(transactiondate_isodate as date)
        end as transaction_date,
        case
            when prefix in (select publishers.prefix from publishers)
                then cast(nullif(value, '') as {{ dbt.type_float() }})
        end as value,
        nullif(value_currency, '') as currency,
        case
            when prefix in (select publishers.prefix from publishers)
                then cast(nullif(value_valuedate, '') as date)
        end as value_date,
        nullif(providerorg_ref, '') as provider_org_ref,
        nullif(providerorg_narrative, '') is not null as provider_org_has_narrative,
        nullif(flowtype_code, '') as flow_type_code,
        nullif(financetype_code, '') as finance_type_code,
        nullif(recipientcountry_code, '') as recipient_country_code,
        nullif(recipientregion_code, '') as recipient_region_code,
        nullif(recipientregion_vocabulary, '') as recipient_region_vocabulary
    from {{ source("iati", "raw_tables_transaction") }}
    where
        prefix in (select publishers.prefix from publishers)
        and transactiontype_code in ('2', '3', '4', '7', '8', '10')
),

data_dump as (
    select cast(cast(data_dump_updated_at as {{ dbt.type_timestamp() }}) as date) as dump_date
    from {{ source("iati", "raw_tables_metadata") }}
),

-- Vocabulary 1, the OECD DAC types of aid, is the default when none is given.
transaction_aid_types as (
    select
        _link_transaction as transaction_link,
        nullif(code, '') as aid_type_code
    from {{ source("iati", "raw_tables_transaction_aidtype") }}
    where coalesce(nullif(vocabulary, ''), '1') = '1'
),

related_activities as (
    select
        _link_activity as activity_link,
        ref as related_iati_identifier,
        type as relation_type
    from {{ source("iati", "raw_tables_relatedactivity") }}
    where type in ('1', '2')
),

-- The scalar subquery fails the build if the metadata holds more than one row.
in_window_transactions as (
    select
        transactions.transaction_link,
        transactions.activity_link,
        activities.prefix,
        activities.iati_identifier,
        activities.reporting_org_ref,
        transactions.transaction_type_code,
        transactions.transaction_date,
        transactions.value,
        transactions.value_date,
        transactions.provider_org_ref,
        transactions.provider_org_has_narrative,
        transactions.recipient_country_code,
        transactions.recipient_region_code,
        transactions.recipient_region_vocabulary,
        coalesce(transactions.currency, activities.default_currency) as currency,
        coalesce(transactions.flow_type_code, activities.default_flow_type_code) as flow_type_code,
        coalesce(
            transactions.finance_type_code, activities.default_finance_type_code
        ) as finance_type_code,
        case
            when transaction_aid_types.transaction_link is not null
                then transaction_aid_types.aid_type_code
            else activities.default_aid_type_code
        end as aid_type_code
    from transactions
    inner join activities
        on transactions.activity_link = activities.activity_link
    left join transaction_aid_types
        on transactions.transaction_link = transaction_aid_types.transaction_link
    where
        transactions.transaction_date >= date '2021-01-01'
        and transactions.transaction_date <= (select data_dump.dump_date from data_dump)
),

-- A link counts whichever side declares it: type 1 names the declaring
-- activity's parent, type 2 its child. Only the chosen copy's links count, and
-- both ends sit in the same publisher.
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

-- A parent's transactions of a type are counted in its children's, so they are
-- dropped where a direct child reports that type in the window. Children are read
-- before this rule, so a whole chain keeps the type only at its foot.
types_reported_by_children as (
    select distinct
        hierarchy_edges.parent_activity_link as activity_link,
        in_window_transactions.transaction_type_code
    from hierarchy_edges
    inner join in_window_transactions
        on hierarchy_edges.child_activity_link = in_window_transactions.activity_link
)

select
    in_window_transactions.transaction_link,
    in_window_transactions.activity_link,
    in_window_transactions.prefix,
    in_window_transactions.iati_identifier,
    in_window_transactions.reporting_org_ref,
    in_window_transactions.transaction_type_code,
    in_window_transactions.transaction_date,
    in_window_transactions.value,
    in_window_transactions.currency,
    in_window_transactions.value_date,
    in_window_transactions.flow_type_code,
    in_window_transactions.finance_type_code,
    in_window_transactions.aid_type_code,
    in_window_transactions.provider_org_ref,
    in_window_transactions.provider_org_has_narrative,
    in_window_transactions.recipient_country_code,
    in_window_transactions.recipient_region_code,
    in_window_transactions.recipient_region_vocabulary
from in_window_transactions
left join types_reported_by_children
    on
        in_window_transactions.activity_link = types_reported_by_children.activity_link
        and in_window_transactions.transaction_type_code
        = types_reported_by_children.transaction_type_code
where types_reported_by_children.activity_link is null
