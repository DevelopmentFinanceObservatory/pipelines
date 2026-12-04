-- The converted pieces summed by year, StatVar, extender, recipient and
-- publisher. Sums are rounded to cents, and those that round to zero, or have
-- no piece with a dollar value, are left out.
with sums as (
    select
        year,
        prefix,
        extender,
        recipient,
        iati_transaction_type,
        population_type,
        financial_flow_type,
        financial_obligation_type,
        netting_basis,
        measure_name,
        type_of_flow,
        type_of_finance,
        cooperation_modality,
        purpose_code,
        type_of_flow_label,
        type_of_finance_label,
        cooperation_modality_label,
        purpose_label,
        'dcid:amount' as measured_property,
        'dcid:measuredValue' as stat_type,
        'dcid:Nominal' as measurement_qualifier,
        {{ round_significant("round(sum(value_usd), 2)") }} as value
    from {{ ref("int_iati_transactions_mapped") }}
    group by all
)

{% set constraints = {
    "nettingBasis": "sums.netting_basis",
    "financialFlowType": "sums.financial_flow_type",
    "financialObligationType": "sums.financial_obligation_type",
    "iatiTransactionType": "sums.iati_transaction_type",
    "crsTypeOfFlow": "sums.type_of_flow",
    "crsTypeOfFinance": "sums.type_of_finance",
    "crsCooperationModality": "sums.cooperation_modality",
    "crsPurpose": "sums.purpose_code",
} %}

select
    {{
        mint_statvar_dcid(
            stat_type_dcid_segment="stat_types.dcid_segment",
            measured_property="sums.measured_property",
            population_type="sums.population_type",
            constraints=constraints,
            measurement_qualifier="sums.measurement_qualifier"
        )
    }} as statvar_dcid,
    -- <flow> <measure> for <purpose> (<finance>[, <modality>])
    {% set flow = strip_label_parenthetical("sums.type_of_flow_label") -%}
    upper(left({{ flow }}, 1)) || substr({{ flow }}, 2)
    || ' ' || sums.measure_name
    || ' for ' || {{ strip_label_parenthetical("sums.purpose_label") }}
    || ' (' || array_to_string([
        {{ strip_label_parenthetical("sums.type_of_finance_label") }},
        {{ strip_label_parenthetical("sums.cooperation_modality_label") }}
    ], ', ')
    || ')' as statvar_name,
    sums.population_type,
    sums.measured_property,
    sums.stat_type,
    {{ list_constraint_properties(constraints) }} as constraint_properties,
    sums.netting_basis,
    sums.financial_flow_type,
    sums.financial_obligation_type,
    sums.iati_transaction_type,
    sums.type_of_flow,
    sums.type_of_finance,
    sums.cooperation_modality,
    sums.purpose_code,
    sums.measurement_qualifier,
    sums.extender as financing_extender,
    sums.recipient as financing_recipient,
    sums.prefix,
    'dcid:CurrencyUSD' as unit,
    sums.year,
    sums.value
from sums
left join {{ ref("stat_type_mapping") }} as stat_types
    on sums.stat_type = stat_types.stat_type
where sums.value != 0
