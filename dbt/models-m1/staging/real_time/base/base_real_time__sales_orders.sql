with

orders as (
    select * from {{ source('real_time', 'orders_raw') }}
),

order_details as (
    select * from {{ source('real_time', 'order_details_raw') }}
),

order_details_agg as (
    select
        sales_order_id::string as sales_order_id,
        array_agg(
            object_construct(
                'SalesOrderDetailID', sales_order_detail_id::string,
                'SalesOrderID', sales_order_id::string,
                'CarrierTrackingNumber', carrier_tracking_number::string,
                'OrderQty', order_qty::int,
                'ProductID', product_id::string,
                'SpecialOfferID', special_offer_id::int,
                'UnitPrice', unit_price::float,
                'UnitPriceDiscount', unit_price_discount::float,
                'LineTotal', line_total::float,
                'ModifiedDate', last_modified::timestamp
            )
        ) as order_details
    from order_details
    group by 1
),

renamed as (
    select
        o.sales_order_id::string                 as sales_order_id,
        o.customer_id::string                    as customer_id,
        o.account_number::string                 as account_number,
        o.bill_to_address_id::number             as bill_to_address_id,
        o.comment::string                        as comment,
        o.credit_card_approval_code::string      as credit_card_approval_code,
        o.credit_card_id::number                 as credit_card_id,
        o.currency_rate_id::number               as currency_rate_id,
        null::string                             as delivery_estimate,
        o.due_date::timestamp                    as due_date,
        o.freight::float                         as freight,
        to_date(o.last_modified::timestamp)      as modified_date,
        o.online_order_flag::integer             as online_order_flag,
        o.order_date::timestamp                  as order_date,
        od.order_details::variant                as order_details,
        o.purchase_order_number::string          as purchase_order_number,
        o.revision_number::number                as revision_number,
        o.sales_order_number::string             as sales_order_number,
        o.sales_person_id::number                as sales_person_id,
        o.ship_date::timestamp                   as ship_date,
        o.ship_method_id::number                 as ship_method_id,
        o.ship_to_address_id::number             as ship_to_address_id,
        o.status::number                         as status,
        o.sub_total::float                       as sub_total,
        o.tax_amt::float                         as tax_amt,
        o.territory_id::number                   as territory_id,
        o.total_due::float                       as total_due
    from orders o
    left join order_details_agg od
        on o.sales_order_id::string = od.sales_order_id
)

select * from renamed
