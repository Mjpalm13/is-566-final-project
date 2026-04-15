with

events as (

    select * from {{ ref('stg_web_analytics') }}

),

customers as (

    select * from {{ ref('stg_adventure_db__customers') }}

),

final as (

    select
        -- event grain (one row per clickstream event)
        e.customer_id,
        e.product_id,
        e.session_id,
        e.page_url,
        e.event_type,
        e.event_timestamp_utc,
        e.raw_loaded_at,
        e.raw_file_name,
        e.dbt_loaded_at,

        -- customer enrichment (nullable if customer_id doesn't match)
        c.full_name,
        c.email_address,
        c.city,
        c.state_province,
        c.country_region,
        c.postal_code,
        c.territory_id
    from events e
    left join customers c
        on e.customer_id = c.customer_id

)

select * from final

