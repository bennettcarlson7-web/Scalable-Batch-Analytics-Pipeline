select
    cast(event_date as date) as event_date,
    country,
    event_type,
    cast(event_count as bigint) as event_count,
    cast(unique_users as bigint) as unique_users,
    cast(total_amount as double) as total_amount,
    cast(avg_amount as double) as avg_amount,
    modeled_at
from read_parquet('../data/lake/gold/daily_event_metrics/**/*.parquet', hive_partitioning = true)
