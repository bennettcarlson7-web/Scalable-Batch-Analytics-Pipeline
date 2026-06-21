{{
  config(
    materialized='incremental',
    unique_key=['event_date', 'country', 'event_type'],
    incremental_strategy='delete+insert'
  )
}}

select
    event_date,
    country,
    event_type,
    event_count,
    unique_users,
    total_amount,
    avg_amount,
    modeled_at
from {{ ref('stg_daily_event_metrics') }}

{% if is_incremental() %}
where event_date >= (
    select coalesce(max(event_date), date '1900-01-01') from {{ this }}
)
{% endif %}
