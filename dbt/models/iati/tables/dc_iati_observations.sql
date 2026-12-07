select
    statvar_dcid as variable,
    year as date,
    financing_extender,
    financing_recipient,
    value,
    unit,
    'dcid:AdministrativeData' as measurement_method,
    prefix
from {{ ref("int_iati_unified") }}
