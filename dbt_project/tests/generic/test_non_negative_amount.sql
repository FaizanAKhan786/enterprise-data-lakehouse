{% test non_negative_amount(model, column_name) %}

select *
from {{ model }}
where {{ column_name }} < 0

{% endtest %}
