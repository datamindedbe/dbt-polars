-- Each line item is identified by its order and line number
select order_key, line_number
from {{ ref('fct_line_items') }}
group by order_key, line_number
having count(*) > 1
