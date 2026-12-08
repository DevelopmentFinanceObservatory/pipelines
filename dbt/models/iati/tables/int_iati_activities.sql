-- An activity a publisher reports for another organisation is that organisation's
-- to report, so secondary-reported copies are dropped before a copy is chosen.
--
-- A publisher can repeat an identifier across its files. The copy kept is the one
-- updated last, then the first by file name and by link, so the choice is stable.
-- lastupdateddatetime is optional, and the engines order nulls differently, so
-- every key says where they go.
with publishers as (
    select prefix
    from {{ ref("iati_publishers") }}
),

activities as (
    select
        _link_activity as activity_link,
        prefix,
        nullif(iatiidentifier, '') as iati_identifier,
        cast(
            nullif(lastupdateddatetime, '')
            as {{ "timestamp" if target.type == "bigquery" else "timestamptz" }}
        ) as last_updated_at,
        dataset,
        nullif(reportingorg_ref, '') as reporting_org_ref,
        nullif(defaultcurrency, '') as default_currency,
        nullif(defaultflowtype_code, '') as default_flow_type_code,
        nullif(defaultfinancetype_code, '') as default_finance_type_code
    from {{ source("iati", "raw_tables_activity") }}
    where
        prefix in (select publishers.prefix from publishers)
        and reportingorg_secondaryreporter is distinct from 't'
),

-- Vocabulary 1, the OECD DAC types of aid, is the default when none is given.
default_aid_types as (
    select
        _link_activity as activity_link,
        nullif(code, '') as aid_type_code
    from {{ source("iati", "raw_tables_defaultaidtype") }}
    where coalesce(nullif(vocabulary, ''), '1') = '1'
),

ranked_activities as (
    select
        *,
        row_number() over (
            partition by prefix, iati_identifier
            order by
                last_updated_at desc nulls last,
                dataset asc nulls last,
                activity_link asc nulls last
        ) as copy_rank
    from activities
),

-- Several defaults leave no single type to fall back on.
single_default_aid_types as (
    select
        activity_link,
        case when count(*) = 1 then min(aid_type_code) end as aid_type_code
    from default_aid_types
    group by activity_link
)

select
    ranked_activities.prefix,
    ranked_activities.iati_identifier,
    ranked_activities.activity_link,
    ranked_activities.dataset,
    ranked_activities.reporting_org_ref,
    ranked_activities.default_currency,
    ranked_activities.default_flow_type_code,
    ranked_activities.default_finance_type_code,
    single_default_aid_types.aid_type_code as default_aid_type_code
from ranked_activities
left join single_default_aid_types
    on ranked_activities.activity_link = single_default_aid_types.activity_link
where ranked_activities.copy_rank = 1
