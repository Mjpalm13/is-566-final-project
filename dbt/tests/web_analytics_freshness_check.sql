{#
    Custom test: verify that the most recent event in the web analytics
    staging model is no more than 24 hours old. This is a data freshness
    check that works independently of dbt's built-in source freshness.

    IMPORTANT:
    We measure freshness using ingestion time (raw_loaded_at) rather than the
    event's timestamp. Event timestamps can legitimately be old (e.g., backfills
    or delayed delivery) even when ingestion is working.

    The test fails (returns a row) if the most recent raw_loaded_at timestamp
    is more than 7 days old. This aligns with a typical student project cadence
    (manual/periodic ingestion) while still catching "pipeline is broken"
    situations.
#}

select 1
from (
    select max(raw_loaded_at) as most_recent
    from {{ ref('stg_web_analytics') }}
) freshness
where datediff('hour', freshness.most_recent, current_timestamp()) > 168

