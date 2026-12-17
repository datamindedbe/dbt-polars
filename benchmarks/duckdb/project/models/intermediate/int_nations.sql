select
    n.nation_key,
    n.nation,
    r.region
from {{ ref('stg_nations') }} as n
inner join {{ ref('stg_regions') }} as r on n.region_key = r.region_key
