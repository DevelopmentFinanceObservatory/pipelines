-- Each piece in US dollars at the DAC table's rate for the year of its
-- transaction date, with its codes mapped to DCIDs. A code that is missing, or
-- that the ontology does not hold, maps to its property's NotReported node.
with rates as (
    select
        observation_about as currency_unit,
        date as year,
        value as rate
    from {{ ref("int_conversion_tables_dac_observations") }}
    where unit = 'dcid:CurrencyPerUSDollar'
),

pieces as (
    select
        *,
        cast(extract(year from transaction_date) as integer) as year
    from {{ ref("int_iati_transactions_resolved") }}
),

converted as (
    select
        pieces.*,
        pieces.value / rates.rate as value_usd
    from pieces
    left join rates
        on
            'dcid:Currency' || pieces.currency = rates.currency_unit
            and pieces.year = rates.year
)

select
    converted.transaction_link,
    converted.prefix,
    converted.year,
    converted.transaction_type_code,
    converted.flow_type_code,
    converted.finance_type_code,
    converted.aid_type_code,
    converted.sector_code,
    converted.currency,
    converted.value,
    converted.extender,
    converted.recipient,
    transaction_types.iati_transaction_type,
    transaction_types.population_type,
    transaction_types.financial_flow_type,
    transaction_types.financial_obligation_type,
    transaction_types.netting_basis,
    transaction_types.measure_name,
    converted.value_usd,
    modality_codes.label as cooperation_modality_label,
    coalesce(flow_codes.dcid, 'dcid:CRSTypeOfFlowNotReported') as type_of_flow,
    coalesce(finance_codes.dcid, 'dcid:CRSTypeOfFinanceNotReported') as type_of_finance,
    coalesce(modality_codes.dcid, 'dcid:CRSCooperationModalityNotReported') as cooperation_modality,
    coalesce(purpose_codes.dcid, 'dcid:CRSPurposeCodeNotReported') as purpose_code,
    coalesce(flow_codes.label, 'not reported') as type_of_flow_label,
    coalesce(finance_codes.label, 'not reported') as type_of_finance_label,
    coalesce(purpose_codes.label, 'not reported') as purpose_label
from converted
left join {{ ref("iati_transaction_types") }} as transaction_types
    on converted.transaction_type_code = transaction_types.transaction_type_code
left join {{ ref("code_mapping") }} as flow_codes
    on
        flow_codes.list = 'dcid:CRSTypeOfFlowEnum'
        and flow_codes.property = 'classificationCode'
        and converted.flow_type_code = flow_codes.code
left join {{ ref("code_mapping") }} as finance_codes
    on
        finance_codes.list = 'dcid:CRSTypeOfFinanceEnum'
        and finance_codes.property = 'classificationCode'
        and converted.finance_type_code = finance_codes.code
left join {{ ref("code_mapping") }} as modality_codes
    on
        modality_codes.list = 'dcid:CRSCooperationModalityEnum'
        and modality_codes.property = 'classificationCode'
        and converted.aid_type_code = modality_codes.code
-- A sector is a 5-digit purpose code, or a 3-digit DAC sector where the
-- transaction gives no 5-digit one, and the purpose codes hold both.
left join {{ ref("code_mapping") }} as purpose_codes
    on
        purpose_codes.list = 'dcid:CRSPurposeCodeEnum'
        and purpose_codes.property = 'classificationCode'
        and converted.sector_code = purpose_codes.code
