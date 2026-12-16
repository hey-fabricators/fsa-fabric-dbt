select
    fhrs_id,
    business_name,
    address_line_1,
    address_line_2,
    address_line_3,
    address_line_4,
    post_code,
    cast(latitude as decimal(9, 6))   as latitude,    -- decimal, not float: keeps the semantic model free of double columns
    cast(longitude as decimal(9, 6))  as longitude
from {{ source('silver', 'establishments') }}
