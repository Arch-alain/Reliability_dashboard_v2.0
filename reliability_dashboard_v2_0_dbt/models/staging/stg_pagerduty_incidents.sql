{{
    config(
        materialized='incremental',
        engine='MergeTree()',
        incremental_strategy='delete+insert',
        unique_key='incident_number',
        order_by='(incident_number, impacted_product)',
        on_schema_change='sync_all_columns'
    )
}}

WITH deduped AS (
    SELECT
        JSONExtractInt(raw_payload, 'incident_number')          AS incident_number,
        JSONExtractString(raw_payload, 'title')                 AS title,
        JSONExtractString(raw_payload, 'status')                AS status,
        JSONExtractString(raw_payload, 'service')               AS service,
        JSONExtractString(raw_payload, 'priority')              AS priority,
        JSONExtractString(raw_payload, 'escalation_policy')     AS escalation_policy,
        JSONExtractString(raw_payload, 'escalation_policy_id')  AS escalation_policy_id,
        parseDateTimeBestEffortOrNull(
            JSONExtractString(raw_payload, 'created_at')
        )                                                       AS created_at,
        parseDateTimeBestEffortOrNull(
            JSONExtractString(raw_payload, 'resolved_at')
        )                                                       AS resolved_at,
        JSONExtractString(raw_payload, 'tta')                   AS tta_raw,
        JSONExtractFloat(raw_payload, 'default_ttr_mins')       AS default_ttr_mins,
        JSONExtractFloat(raw_payload, 'actual_ttr_mins')        AS actual_ttr_mins,
        JSONExtractString(raw_payload, 'category')              AS category,
        JSONExtractString(raw_payload, 'external_partner')      AS external_partner,
        JSONExtractString(raw_payload, 'Application Impact')    AS application_impact,
        JSONExtractString(raw_payload, 'infrastructure_impact') AS infrastructure_impact,
        if(
            JSONType(raw_payload, 'impacted_product') = 'Array',
            arrayMap(x -> trimBoth(x), JSONExtract(raw_payload, 'impacted_product', 'Array(String)')),
            arrayMap(x -> trimBoth(x), splitByChar(',', JSONExtractString(raw_payload, 'impacted_product')))
        )                                                       AS impacted_products_arr,
        ingested_at
    FROM {{ source('bronze_layer', 'raw_pagerduty_v1') }}

    {% if is_incremental() %}
        WHERE ingested_at > (SELECT max(ingested_at) FROM {{ this }})
    {% endif %}

    ORDER BY incident_number, ingested_at DESC
    LIMIT 1 BY incident_number
)

SELECT
    incident_number,
    title,
    status,
    service,
    escalation_policy,
    escalation_policy_id,
    created_at,
    resolved_at,
    priority,
    tta_raw,
    -- Parse Python timedelta string ("0:00:04" or "2 days, 01:15:30") into minutes
    round(
        if(position(tta_raw, 'day') > 0, toFloat64OrZero(splitByChar(' ', tta_raw)[1]) * 1440.0, 0.0)
        + (toFloat64OrZero(splitByChar(':', splitByString(', ', tta_raw)[-1])[1]) * 60.0)
        + toFloat64OrZero(splitByChar(':', splitByString(', ', tta_raw)[-1])[2])
        + (toFloat64OrZero(splitByChar(':', splitByString(', ', tta_raw)[-1])[3]) / 60.0),
        2
    )                                                           AS tta_mins,
    default_ttr_mins,
    actual_ttr_mins,
    impacted_product,
    category,
    external_partner,
    application_impact,
    infrastructure_impact,
    ingested_at
FROM deduped
ARRAY JOIN impacted_products_arr AS impacted_product
WHERE impacted_product != ''