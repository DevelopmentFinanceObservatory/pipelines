-- The converted pieces summed by year, StatVar, extender, recipient and
-- publisher. Sums are rounded to cents, and those that round to zero, or have
-- no piece with a dollar value, are left out.
{%- set flow_missing = "type_of_flow = 'dcid:CRSTypeOfFlowNotReported'" %}
{%- set finance_missing = "type_of_finance = 'dcid:CRSTypeOfFinanceNotReported'" %}
{%- set modality_missing = "cooperation_modality = 'dcid:CRSCooperationModalityNotReported'" %}
{%- set purpose_missing = "purpose_code = 'dcid:CRSPurposeCodeNotReported'" %}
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
        -- The name's parts: each reported code's label, and the list of those
        -- not reported, with its last item apart so the list can read "x and y"
        case
            when not {{ flow_missing }}
                then {{ strip_label_parenthetical("type_of_flow_label") }}
        end as flow_name,
        case
            when not {{ finance_missing }}
                then {{ strip_label_parenthetical("type_of_finance_label") }}
        end as finance_name,
        case
            when not {{ modality_missing }}
                then {{ strip_label_parenthetical("cooperation_modality_label") }}
        end as modality_name,
        case
            when not {{ purpose_missing }}
                then {{ strip_label_parenthetical("purpose_label") }}
        end as purpose_name,
        array_to_string([
            case when {{ flow_missing }} then 'flow type' end,
            case when {{ finance_missing }} then 'finance type' end,
            case when {{ modality_missing }} then 'modality' end,
            case when {{ purpose_missing }} then 'purpose' end
        ], ', ') as missing_parts,
        coalesce(
            case when {{ purpose_missing }} then 'purpose' end,
            case when {{ modality_missing }} then 'modality' end,
            case when {{ finance_missing }} then 'finance type' end,
            case when {{ flow_missing }} then 'flow type' end
        ) as last_missing_part,
        case when {{ flow_missing }} then 1 else 0 end
        + case when {{ finance_missing }} then 1 else 0 end
        + case when {{ modality_missing }} then 1 else 0 end
        + case when {{ purpose_missing }} then 1 else 0 end as missing_part_count,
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
    -- <flow> <measure> for <purpose> (<finance>, <modality>; <parts> not reported),
    -- with a part not reported named only in the closing list
    {%- set name %}
        array_to_string([
            sums.flow_name,
            sums.measure_name,
            'for ' || sums.purpose_name
        ], ' ')
        || coalesce(' (' || nullif(array_to_string([
            nullif(array_to_string([sums.finance_name, sums.modality_name], ', '), ''),
            case sums.missing_part_count
                when 0 then null
                when 1 then sums.last_missing_part
                when 2 then replace(sums.missing_parts, ', ', ' and ')
                else
                    left(
                        sums.missing_parts,
                        length(sums.missing_parts) - length(sums.last_missing_part)
                    )
                    || 'and ' || sums.last_missing_part
            end || ' not reported'
        ], '; '), '') || ')', '')
    {%- endset %}
    upper(left({{ name }}, 1)) || substr({{ name }}, 2) as statvar_name,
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
