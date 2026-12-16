select
    a.local_authority_code,
    a.local_authority_id,
    a.local_authority_name,
    a.region_name,
    r.region_code
from {{ source('silver', 'authorities') }} a
left join {{ source('silver', 'regions') }} r on r.region_name = a.region_name
