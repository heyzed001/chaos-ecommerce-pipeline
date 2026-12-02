with typed as (
    select
        nullif(trim({{ record_value('customer_id') }}::varchar), '') as customer_id,
        nullif(trim({{ record_value('first_name') }}::varchar), '') as first_name,
        nullif(trim({{ record_value('last_name') }}::varchar), '') as last_name,
        nullif(lower(trim({{ record_value('email') }}::varchar)), '') as email,
        nullif(trim({{ record_value('phone') }}::varchar), '') as phone,
        nullif(trim({{ record_value('address_line') }}::varchar), '') as address_line,
        nullif(trim({{ record_value('city') }}::varchar), '') as city,
        nullif(trim({{ record_value('region') }}::varchar), '') as region,
        nullif(trim({{ record_value('country') }}::varchar), '') as country,
        nullif(trim({{ record_value('postal_code') }}::varchar), '') as postal_code,
        {{ source_date(record_value('signup_date')) }} as signup_date,
        lower(trim({{ record_value('customer_segment') }}::varchar)) as customer_segment,
        {{ source_timestamp(record_value('updated_at')) }} as updated_at,
        _event_id,
        _batch_date,
        _source_file,
        _loaded_at
    from {{ source('raw', 'customers') }}
)

select
    *,
    email is null as is_email_missing,
    phone is null as is_phone_missing
from typed
qualify row_number() over (
    partition by customer_id
    order by updated_at desc nulls last, _batch_date desc, _event_id desc
) = 1
