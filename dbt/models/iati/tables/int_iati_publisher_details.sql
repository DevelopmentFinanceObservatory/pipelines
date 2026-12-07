-- The IATI Registry's details, falling back on the seed's for a publisher it no
-- longer lists, so a withdrawn publisher keeps a provenance that clears its series.
select
    publishers.prefix,
    publishers.provenance_dcid,
    coalesce(reporting_orgs.name, publishers.name) as name,
    coalesce(
        reporting_orgs.organisation_identifier, publishers.organisation_identifier
    ) as organisation_identifier,
    coalesce(
        reporting_orgs.default_licence_code, publishers.default_licence_code
    ) as default_licence_code
from {{ ref("iati_publishers") }} as publishers
left join {{ ref("stg_iati_bulk_data_reporting_orgs") }} as reporting_orgs
    on publishers.prefix = reporting_orgs.prefix
