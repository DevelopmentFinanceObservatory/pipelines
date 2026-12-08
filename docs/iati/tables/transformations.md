## What this dataset holds

Transactions that organisations publish under the IATI Standard, summed by year,
publisher, transaction type, extender and recipient, from 2021 to the day of the latest
IATI data, in current US dollars. Each publisher's data has its own provenance, and together
the provenances make up one IATI dataset. Publishers report the current year as it
happens, so it is partial, and each provenance names it in `partialObservationDate`.

## Download the source data

The pipeline downloads IATI Tables, a snapshot of every file on the IATI Registry,
each time a new snapshot appears, with the Registry's lists of publishers and files.
Publishers add, change and remove their data at any time, so the data reflects each
publisher's files on the day of the snapshot.

## Select publishers

Any organisation can publish IATI data. The dataset holds the publishers the DFO has
vetted, and holds back any whose data is almost certainly wrong until the publisher
corrects it. An activity a publisher reports on another organisation's behalf, marked as
secondary reported, is left out, since it is that organisation's to report. Where a
publisher repeats an activity across its files, the copy updated last is kept.

## Select transactions

Six transaction types are kept: outgoing commitments (2), disbursements (3),
expenditure (4), reimbursements (7), purchases of equity (8) and credit guarantees (10).
The rest record money received, pledges, or repayments and sales flowing back to the
publisher. Transactions are kept when dated from 1 January 2021 to the day of the
snapshot.

An activity can sit under a parent activity in a hierarchy, and a parent often reports
the same money as its children. Where a child reports a transaction type, the parent's
transactions of that type are left out, so a type counts only at the lowest level of
the hierarchy that reports it.

## Split by sector and recipient

A transaction that names one sector takes it, and one that names several has its
sector reported as `CRSPurposeCodeNotReported`. A transaction that names none has its value split
across its activity's sectors by their percentages. A sector is a 5-digit purpose code
of the OECD's Development Assistance Committee (DAC), or a 3-digit DAC sector where no
5-digit code is given. Sectors in other vocabularies are ignored.

Recipients split the same way. A transaction that names a country or region takes it,
and otherwise its value is split across its activity's countries and regions by their
percentages. A transaction or activity with no sector or no recipient keeps its whole
value on that side, so the pieces always add back to the transaction.

## Identify who extended the money

Each figure's `financingExtender` is the organisation in the transaction's
[provider-org](https://iatistandard.org/en/iati-standard/203/activity-standard/iati-activities/iati-activity/transaction/provider-org/).
A provider-org with neither a reference nor a name means the publisher's own money, and
the extender is the activity's
[reporting-org](https://iatistandard.org/en/iati-standard/203/activity-standard/iati-activities/iati-activity/reporting-org/).
The reference is matched to an organisation on its full IATI organisation identifier.

A provider given only by name, or by a reference that matches no organisation, becomes
an unresolved party, one for each publisher, such as "unidentified provider named by
African Development Bank (IATI)". The provenance still records which publisher
reported it.

## Identify the recipient

Each figure's `financingRecipient` is the
[recipient-country](https://iatistandard.org/en/iati-standard/203/activity-standard/iati-activities/iati-activity/transaction/recipient-country/),
matched on its ISO code, or the
[recipient-region](https://iatistandard.org/en/iati-standard/203/activity-standard/iati-activities/iati-activity/transaction/recipient-region/),
an OECD DAC region matched on its DAC code. Regions in other vocabularies are ignored.
Where there is no recipient, or a code matches no country or region, the recipient is
"developing countries, unspecified" (`DACBilateralUnallocated`).

## Convert to US dollars

Each value is converted from its currency, the transaction's or else the activity's
default, at the ONE Conversion Tables (DAC) rate for the year of the transaction date.
The DAC donors' rates come from the OECD's DAC1 table, which adds a year each April.
For the years after DAC1's latest, the rate comes from the IMF World Economic Outlook,
which projects the current year, so the latest values can move when DAC1 catches up.

A transaction in a currency with no rate for its year is left out. These include every
transaction in Special Drawing Rights (XDR), which the table does not carry.

## Map codes to concepts

Flow type, finance type, aid type and sector map to the concepts of the OECD's
Creditor Reporting System (CRS), so IATI series share their constraints with the CRS:
`crsTypeOfFlow`, `crsTypeOfFinance`, `crsCooperationModality` and `crsPurpose`. Each comes from the transaction, or else the
activity's default, and aid types are read from the OECD DAC vocabulary only. A code
that is missing, or that has no concept, is reported as its property's not-reported node, such as
`CRSTypeOfFlowNotReported`.

## Publish each transaction type as its own series

Every series carries its IATI transaction type in `iatiTransactionType`, and the type
sets what kind of money the series measures:

- Outgoing commitments and credit guarantees are `FinancialObligation`s, of
  `financialObligationType` `Commitment` and `Guarantee`.
- Disbursements, expenditure, reimbursements and purchases of equity are
  `FinancialFlow`s, of `financialFlowType` `Disbursement`, gross.

Publishers use the types differently. Some UN agencies, for instance, report
expenditure and no disbursements, so a publisher's money spent can sit under either.

## Aggregate totals

Pieces sharing the year, series, extender, recipient and publisher are summed and
rounded to the cent. Sums that round to zero are left out. Every observation carries
`measurementMethod` `AdministrativeData`, and every figure is in US dollars at current
prices.

## Cite each publisher

Each publisher has its own provenance, such as "IATI data from African Development
Bank", naming its IATI organisation identifier and linking its IATI Dashboard page. It lists
every file that contributed a transaction and carries the licence the publisher declares for its
data. Its release date is the day of the snapshot.

A publisher that leaves the IATI Registry, or has no transactions in scope, keeps its
provenance with no observations, so its series are removed from the graph.
