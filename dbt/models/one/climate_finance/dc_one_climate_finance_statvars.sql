select statvars.*  -- noqa: AM04
from {{ ref("int_climate_finance_statvars") }} as statvars
where statvars.dcid in (
    select mapped.statvar_dcid
    from {{ ref("int_climate_finance_mapped") }} as mapped
    where mapped.import_name = 'one_climate_finance'
)
