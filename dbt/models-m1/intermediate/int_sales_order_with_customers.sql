{#
  Denormalized sales + customer attributes for Snowsight dashboards
  (e.g. daily sales over time, breakdown by customer country).
#}

with

sales_orders as (

    select * from {{ ref('stg_ecom__sales_orders') }}

),

customers as (

    select * from {{ ref('stg_adventure_db__customers') }}

),

enriched as (

    select
        so.sales_order_id,
        so.sales_order_number,
        so.customer_id,
        so.order_date,
        date_trunc('day', so.order_date)::date as order_day,
        so.status,
        so.online_order_flag,
        so.sub_total,
        so.tax_amt,
        so.freight,
        so.total_due,
        so.shipping_method,
        so.delivery_estimate_days,

        c.first_name,
        c.middle_name,
        c.last_name,
        c.full_name,
        c.email_address,
        c.address_line_1,
        c.address_line_2,
        c.city,
        c.state_province,
        c.country_region,
        c.postal_code,
        c.account_number as customer_account_number,

        array_size(so.order_details) as line_item_count

    from sales_orders so
    left join customers c
        on so.customer_id::varchar = c.customer_id::varchar

)

select * from enriched
