{{ config(
    materialized='incremental',
    engine='MergeTree()',
    incremental_strategy='delete+insert',
    unique_key='incident_number',
    order_by='(created_date, impacted_product, incident_number)',
    on_schema_change='sync_all_columns'
) }}

WITH staged AS (
    SELECT *
    FROM {{ ref('stg_pagerduty_incidents') }}

    {% if is_incremental() %}
        -- Pull only incidents newly landed or updated in staging
        WHERE ingested_at > (SELECT max(ingested_at) FROM {{ this }})
    {% endif %}
),

product_counts AS (
    SELECT
        incident_number,
        count() AS impacted_product_count
    FROM staged
    GROUP BY incident_number
)

SELECT
    -- Unique key for (incident_number, impacted_product)
    concat(toString(s.incident_number), '_', s.impacted_product) AS incident_product_key,

    -- Core identifiers
    s.incident_number,
    s.title,
    s.status,
    s.service,
    s.priority,
    s.escalation_policy,

    -- Context & impact dimensions
    s.impacted_product,
    s.category,
    s.external_partner,
    s.application_impact,
    s.infrastructure_impact,

    -- Timestamps & pre-built date buckets for Metabase
    s.created_at,
    s.resolved_at,
    coalesce(toDate(s.created_at), toDate('1970-01-01'))         AS created_date,
    toStartOfWeek(s.created_at)                                  AS created_week,
    toStartOfMonth(s.created_at)                                 AS created_month,

    -- TTA & TTR metrics
    s.tta_raw,
    coalesce(s.tta_mins, 0.0)                                    AS tta_mins,
    s.default_ttr_mins,
    s.actual_ttr_mins,
    if(
        s.actual_ttr_mins > 0,
        s.actual_ttr_mins,
        s.default_ttr_mins
    )                                                            AS effective_ttr_mins,
    round(
        if(s.actual_ttr_mins > 0, s.actual_ttr_mins, s.default_ttr_mins) / 60.0,
        2
    )                                                            AS effective_ttr_hours,

    -- Actual downtime = voted/effective TTR + TTA
    round(
        if(s.actual_ttr_mins > 0, s.actual_ttr_mins, s.default_ttr_mins)
        + coalesce(s.tta_mins, 0.0),
        2
    )                                                            AS actual_downtime_mins,
    round(
        (
            if(s.actual_ttr_mins > 0, s.actual_ttr_mins, s.default_ttr_mins)
            + coalesce(s.tta_mins, 0.0)
        ) / 60.0,
        2
    )                                                            AS actual_downtime_hours,

    -- Useful flags for Metabase filtering
    (s.actual_ttr_mins > 0 AND s.actual_ttr_mins != s.default_ttr_mins) AS is_ttr_adjusted,
    (p.impacted_product_count > 1)                                      AS is_multi_product,
    p.impacted_product_count,

    s.ingested_at
FROM staged AS s
INNER JOIN product_counts AS p
    ON s.incident_number = p.incident_number