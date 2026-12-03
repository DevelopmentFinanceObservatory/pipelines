-- A transaction naming no provider at all, by identifier or by name, is the
-- reporting organisation's own money. One named only by narrative, or by an
-- identifier the DFO holds no node for, is minted as the publisher's unresolved
-- party.
with organisations as (
    select
        code as iati_organisation_code,
        dcid
    from {{ ref("code_mapping") }}
    where property = 'iatiOrganizationCode'
),

countries as (
    select
        code as iso_code,
        dcid
    from {{ ref("code_mapping") }}
    where list = 'dcid:Country' and property = 'isoCode'
),

-- Vocabulary 1 regions are the DAC's recipient regions.
regions as (
    select
        code as dac_code,
        dcid
    from {{ ref("code_mapping") }}
    where list = 'dcid:DACRecipientUnallocatedByCountry' and property = 'dacCode'
),

pieces as (
    select
        *,
        case
            when provider_org_ref is null and not provider_org_has_narrative
                then reporting_org_ref
            else provider_org_ref
        end as extender_org_ref
    from {{ ref("int_iati_transactions_split") }}
)

select
    pieces.transaction_link,
    pieces.activity_link,
    pieces.prefix,
    pieces.iati_identifier,
    pieces.transaction_type_code,
    pieces.transaction_date,
    pieces.value,
    pieces.currency,
    pieces.value_date,
    pieces.flow_type_code,
    pieces.finance_type_code,
    pieces.aid_type_code,
    pieces.sector_vocabulary,
    pieces.sector_code,
    pieces.extender_org_ref,
    pieces.recipient_country_code,
    pieces.recipient_region_code,
    coalesce(organisations.dcid, 'dcid:IATIUnresolvedParty/' || pieces.prefix) as extender,
    coalesce(countries.dcid, regions.dcid, 'dcid:DACBilateralUnallocated') as recipient
from pieces
left join organisations
    on pieces.extender_org_ref = organisations.iati_organisation_code
left join countries
    on pieces.recipient_country_code = countries.iso_code
left join regions
    on pieces.recipient_region_code = regions.dac_code
