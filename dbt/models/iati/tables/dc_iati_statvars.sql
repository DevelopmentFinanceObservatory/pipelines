select distinct
    statvar_dcid as dcid,
    statvar_name as name,
    population_type,
    measured_property,
    stat_type,
    constraint_properties,
    netting_basis,
    financial_flow_type,
    financial_obligation_type,
    iati_transaction_type,
    type_of_flow,
    type_of_finance,
    cooperation_modality,
    purpose_code,
    measurement_qualifier,
    'financingExtender,financingRecipient' as observation_properties
from {{ ref("int_iati_unified") }}
