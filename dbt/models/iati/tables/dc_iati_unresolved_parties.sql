select  -- noqa: ST06
    'dcid:IATIUnresolvedParty/' || prefix as dcid,
    'dcid:IATIUnresolvedParty' as type_of,
    'unidentified provider named by ' || name || ' (IATI)' as name
from {{ ref("int_iati_publisher_details") }}
