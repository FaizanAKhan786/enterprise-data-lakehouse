with stores as (
    select
        store_id,
        store_code,
        store_name,
        store_type,
        country,
        city,
        region,
        opened_date,
        is_active,
        updated_at
    from {{ ref('stg_stores') }}
),

fallback_unknown as (
    select
        'STORE-UNKNOWN' as store_id,
        'UNK-000' as store_code,
        'Digital / Unassigned Fulfillment' as store_name,
        'online' as store_type,
        'US' as country,
        'Virtual' as city,
        'NA' as region,
        cast('2020-01-01' as date) as opened_date,
        true as is_active,
        {{ cast_timestamp("'2020-01-01T00:00:00Z'") }} as updated_at
)

select * from stores
union all
select * from fallback_unknown
where not exists (select 1 from stores where stores.store_id = 'STORE-UNKNOWN')
