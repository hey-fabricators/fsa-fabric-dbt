-- Grain: one row per establishment (current-rating snapshot).
-- Rows with no real rating date are dropped: the source uses 1900/1901 sentinels
-- for Exempt / AwaitingInspection / AwaitingPublication.
-- Types are explicit: the rating and the three inspector scores are integers, rating_date is a date.
select
    fhrs_id,
    local_authority_code,
    cast(rating_value as int)                    as rating_value,
    cast(rating_date as date)                    as rating_date,
    cast(hygiene_score as int)                   as hygiene_score,
    cast(structural_score as int)                as structural_score,
    cast(confidence_in_management_score as int)  as confidence_in_management_score,
    new_rating_pending,
    1 as rating_count
from {{ source('silver', 'establishments') }}
where rating_date > '1901-01-01'
