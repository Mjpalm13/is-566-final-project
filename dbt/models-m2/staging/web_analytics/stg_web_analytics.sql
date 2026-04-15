with

source as (

    select * from {{ source('web_analytics', 'web_analytics_raw') }}

),

cleaned as (

    select
        customer_id::string                 as customer_id,
        product_id::string                  as product_id,
        session_id::string                  as session_id,
        page_url::string                    as page_url,
        event_type::string                  as event_type,

        -- Stored as TIMESTAMP_NTZ in RAW_EXT; treat as UTC consistently.
        event_timestamp::timestamp_ntz      as event_timestamp_utc,

        _loaded_at::timestamp_ntz           as raw_loaded_at,
        _file_name::string                  as raw_file_name,

        current_timestamp()                 as dbt_loaded_at
    from source

)

select * from cleaned

