with typed as (
    select
        nullif(trim({{ record_value('order_id') }}::varchar), '') as order_id,
        nullif(trim({{ record_value('customer_id') }}::varchar), '') as customer_id,
        {{ source_timestamp(record_value('order_placed_at')) }} as order_placed_at,
        lower(trim({{ record_value('order_status') }}::varchar)) as order_status,
        upper(trim({{ record_value('order_currency') }}::varchar)) as order_currency,
        {{ record_value('shipping_cost') }}::decimal(12, 2) as shipping_cost,
        {{ record_value('order_total') }}::decimal(12, 2) as order_total,
        lower(trim({{ record_value('payment_method') }}::varchar)) as payment_method,
        nullif(lower(trim({{ record_value('loyalty_tier') }}::varchar)), '') as loyalty_tier,
        {{ source_timestamp(record_value('updated_at')) }} as updated_at,
        _event_id,
        _batch_date,
        _source_file,
        _loaded_at
    from {{ source('raw', 'orders') }}
)

select *
from typed
qualify row_number() over (
    partition by order_id
    order by updated_at desc nulls last, _batch_date desc, _event_id desc
) = 1
