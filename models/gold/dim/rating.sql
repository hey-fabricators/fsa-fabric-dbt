-- FHRS 0-5 only; the fact excludes unscored ratings. Lower scores are better in the fact,
-- higher rating_value is better.
select
    cast(rating_name as int) as rating_value,
    cast(rating_name as int) as rating_sort,
    rating_key_name as rating_label
from {{ source('silver', 'ratings') }}
where scheme_type_id = 1
