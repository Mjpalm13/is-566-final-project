{#
  Raw CSV loads as VARCHAR. Pandas can write literal 'NaN'; Snowflake rejects that for NUMBER.
#}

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
                'OrderQty', {{ try_number_from_raw('order_qty') }},
                'ProductID', product_id::string,
                'SpecialOfferID', {{ try_number_from_raw('special_offer_id') }},
                'UnitPrice', {{ try_double_from_raw('unit_price') }},
                'UnitPriceDiscount', {{ try_double_from_raw('unit_price_discount') }},
                'LineTotal', {{ try_double_from_raw('line_total') }},
                'ModifiedDate', {{ try_ts_from_raw('last_modified') }}
            )
        ) as order_details
    from order_details
    group by 1
),

renamed as (
    select
        o.sales_order_id::string                                      as sales_order_id,
        o.customer_id::string                                         as customer_id,
        o.account_number::string                                      as account_number,
        {{ try_number_from_raw('o.bill_to_address_id') }}              as bill_to_address_id,
        o.comment::string                                             as comment,
        o.credit_card_approval_code::string                           as credit_card_approval_code,
        {{ try_number_from_raw('o.credit_card_id') }}                  as credit_card_id,
        {{ try_number_from_raw('o.currency_rate_id') }}                as currency_rate_id,
        null::string                                                  as delivery_estimate,
        {{ try_ts_from_raw('o.due_date') }}                            as due_date,
        {{ try_double_from_raw('o.freight') }}                         as freight,
        to_date({{ try_ts_from_raw('o.last_modified') }})             as modified_date,
        {{ try_number_from_raw('o.online_order_flag') }}::integer      as online_order_flag,
        {{ try_ts_from_raw('o.order_date') }}                          as order_date,
        od.order_details::variant                                     as order_details,
        o.purchase_order_number::string                               as purchase_order_number,
        {{ try_number_from_raw('o.revision_number') }}               as revision_number,
        o.sales_order_number::string                                  as sales_order_number,
        {{ try_number_from_raw('o.sales_person_id') }}                 as sales_person_id,
        {{ try_ts_from_raw('o.ship_date') }}                           as ship_date,
        {{ try_number_from_raw('o.ship_method_id') }}                  as ship_method_id,
        {{ try_number_from_raw('o.ship_to_address_id') }}             as ship_to_address_id,
        {{ try_number_from_raw('o.status') }}                          as status,
        {{ try_double_from_raw('o.sub_total') }}                      as sub_total,
        {{ try_double_from_raw('o.tax_amt') }}                        as tax_amt,
        {{ try_number_from_raw('o.territory_id') }}                    as territory_id,
        {{ try_double_from_raw('o.total_due') }}                       as total_due
    from orders o
    left join order_details_agg od
        on o.sales_order_id::string = od.sales_order_id
)

select * from renamed
