-- One row per publisher, including one with no observations, whose provenance
-- stays so that an ingest clears its series.
with data_dump as (
    select cast(cast(data_dump_updated_at as {{ dbt.type_timestamp() }}) as date) as dump_date
    from {{ source("iati", "raw_tables_metadata") }}
),

observation_range as (
    select
        prefix,
        cast(min(date) as string) as earliest_observation_date,
        cast(max(date) as string) as latest_observation_date
    from {{ ref("dc_iati_observations") }}
    group by prefix
),

files as (
    select
        prefix,
        array_agg(source_data_url order by source_data_url) as source_data_url
    from {{ ref("int_iati_contributing_files") }}
    group by prefix
)

select  -- noqa: ST06
    publishers.prefix,
    publishers.provenance_dcid as dcid,
    'IATI data from ' || publishers.name as name,
    'Data published by ' || publishers.name
    || ' under the IATI Standard, as IATI organisation '
    || publishers.organisation_identifier || '.' as description,
    iati_source.dcid as source,
    iati_dataset.dcid as is_part_of,
    'https://dashboard.iatistandard.org/publishers/' || publishers.prefix || '/' as url,
    files.source_data_url,
    licences.license,
    licences.license_type,
    publishers.name || ', IATI data, https://dashboard.iatistandard.org/publishers/'
    || publishers.prefix || '/' as license_attribution,
    cast(data_dump.dump_date as string) as imported_source_release_date,
    observation_range.earliest_observation_date,
    observation_range.latest_observation_date,
    -- The dump holds the year it was taken in only up to that day.
    cast(extract(year from data_dump.dump_date) as string) as partial_observation_date
from {{ ref("int_iati_publisher_details") }} as publishers
cross join data_dump
cross join {{ ref("iati_source") }} as iati_source
cross join {{ ref("iati_dataset") }} as iati_dataset
left join {{ ref("iati_licences") }} as licences
    on publishers.default_licence_code = licences.licence_code
left join observation_range
    on publishers.prefix = observation_range.prefix
left join files
    on publishers.prefix = files.prefix
