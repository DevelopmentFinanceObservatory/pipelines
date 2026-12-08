select
    short_name as prefix,  -- noqa: RF04
    nullif(human_readable_name, '') as name,
    nullif(organisation_identifier, '') as organisation_identifier,
    nullif(default_licence_id, '') as default_licence_code
from {{ source("iati_bulk_data", "raw_bulk_data_reporting_orgs") }}
