with

source as (
    select * from {{ source('real_time', 'chat_logs_raw') }}
),

renamed as (
    select
        raw:_id::string                   as chat_id,
        raw:customer_id::string           as customer_id,
        raw:last_modified::timestamp      as last_modified,
        raw                              as raw
    from source
)

select * from renamed
