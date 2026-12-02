with typed as (
    select
        nullif(trim({{ record_value('order_item_id') }}::varchar), '') as order_item_id,
        nullif(trim({{ record_value('order_id') }}::varchar), '') as order_id,
        nullif(trim({{ record_value('product_id') }}::varchar), '') as product_id,
        {{ record_value('line_number') }}::integer as line_number,
        {{ record_value('quantity') }}::integer as quantity,
        {{ record_value('unit_price') }}::decimal(12, 2) as unit_price,
        {{ record_value('unit_cost') }}::decimal(12, 2) as unit_cost,
        {{ record_value('discount_amount') }}::decimal(12, 2) as discount_amount,
        {{ record_value('line_total') }}::decimal(12, 2) as line_total,
        _event_id,
        _batch_date,
        _source_file,
        _loaded_at
    from {{ source('raw', 'order_items') }}
)

select *
from typed
qualify row_number() over (
    partition by order_item_id
    order by _batch_date desc, _event_id desc
) = 1
