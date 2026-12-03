-- Every observation of the DAC table, one row per StatVar, entity and year.
--
-- The rates fill per currency. A currency DAC1 reports takes DAC1's rate in
-- every year DAC1 has and the IMF table's in the years after DAC1's latest, and
-- every other currency takes the IMF table's, so aid to Kenya converts to Kenyan
-- shillings. A currency DAC1 reports has no rate in the years before its donor
-- reported. From 1999 each donor's own currency
-- reproduces the OECD's national-currency amounts. Before 1999 the euro rate is
-- EU Institutions' ECU rate, while donors' DAC1 euro amounts are legacy
-- currencies converted at the fixed rates. The deflators come from DAC1 alone.
--
-- A rate filled from an IMF projection carries IMFProjection as its measurement
-- method. A reported row carries none. The StatVar join is a left join, so a
-- series with no StatVar leaves a null the not_null test on variable catches.
with dac_latest_years as (
    select
        currency,
        max(year) as latest_year
    from {{ ref("int_conversion_tables_dac_rates") }}
    group by currency
),

imf_fill_rates as (
    select
        imf.currency_unit,
        imf.year,
        imf.rate,
        imf.is_estimate
    from {{ ref("int_conversion_tables_imf_rates") }} as imf
    left join dac_latest_years as dac_latest
        on imf.currency = dac_latest.currency
    where
        dac_latest.latest_year is null
        or imf.year > dac_latest.latest_year
),

table_values as (
    select
        'exchange_rate' as series,
        currency_unit as observation_about,
        year,
        rate as value,
        is_estimate
    from {{ ref("int_conversion_tables_dac_rates") }}

    union all

    select
        'exchange_rate' as series,
        currency_unit as observation_about,
        year,
        rate as value,
        is_estimate
    from imf_fill_rates

    union all

    select
        'deflator' as series,
        entity as observation_about,
        year,
        deflator as value,
        is_estimate
    from {{ ref("int_conversion_tables_dac_deflators") }}
),

statvars as (
    select
        series,
        statvar_dcid,
        unit
    from {{ ref("int_conversion_tables_statvars") }}
    where recipe = 'dcid:ConversionRecipeDAC'
)

select
    statvars.statvar_dcid as variable,
    table_values.year as date,
    table_values.observation_about,
    table_values.value,
    statvars.unit,
    case when table_values.is_estimate then 'dcid:IMFProjection' end
        as measurement_method
from table_values
left join statvars
    on table_values.series = statvars.series
