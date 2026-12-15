{% test no_overlapping_scd_intervals(model, key_column, valid_from_col='valid_from', valid_to_col='valid_to') %}

with ordered as (
    select
        {{ key_column }} as business_key,
        {{ valid_from_col }} as valid_from,
        {{ valid_to_col }} as valid_to,
        lead({{ valid_from_col }}) over (
            partition by {{ key_column }}
            order by {{ valid_from_col }}
        ) as next_valid_from
    from {{ model }}
)

select *
from ordered
where next_valid_from is not null
  and (
      valid_to is null
      or valid_to > next_valid_from
  )

{% endtest %}
