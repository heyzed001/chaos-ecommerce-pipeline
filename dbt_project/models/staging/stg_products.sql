with typed as (
    select
        nullif(trim({{ record_value('product_id') }}::varchar), '') as product_id,
        nullif(trim({{ record_value('product_name') }}::varchar), '') as product_name,
        nullif(trim({{ record_value('category') }}::varchar), '') as category,
        nullif(trim({{ record_value('subcategory') }}::varchar), '') as subcategory,
        nullif(trim({{ record_value('brand') }}::varchar), '') as brand,
        {{ record_value('list_price') }}::decimal(12, 2) as list_price,
        {{ record_value('cost_price') }}::decimal(12, 2) as cost_price,
        {{ record_value('is_active') }}::boolean as is_active,
        {{ source_timestamp(record_value('created_at')) }} as created_at,
        {{ source_timestamp(record_value('updated_at')) }} as updated_at,
        _event_id,
        _batch_date,
        _source_file,
        _loaded_at
    from {{ source('raw', 'products') }}
)

select *
from typed
qualify row_number() over (
    partition by product_id
    order by updated_at desc nulls last, _batch_date desc, _event_id desc
) = 1
