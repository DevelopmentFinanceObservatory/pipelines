select
    datasets.short_name as dataset,
    datasets.reporting_org_short_name as prefix,  -- noqa: RF04
    -- sqlfluff reads the struct field as a table reference.
    nullif(
        datasets.last_known_good_dataset.cached_dataset_url_xml,  -- noqa: RF01
        ''
    ) as source_data_url
from {{ source("iati_bulk_data", "raw_bulk_data_datasets") }} as datasets
