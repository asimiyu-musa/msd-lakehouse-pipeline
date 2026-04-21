-- models/staging/stg_dim_artist.sql
-- Thin view over the raw dim_artist table.

with source as (
    select * from {{ source('polyphonic_raw', 'dim_artist') }}
),

cleaned as (
    select
        artist_id,
        artist_name,

        -- location: empty string already cleaned to NULL by Spark
        location,
        latitude,
        longitude,

        -- flag whether geo data is available
        case
            when latitude is not null and longitude is not null
            then true
            else false
        end as has_geo,

        artist_hotness,
        familiarity,
        musicbrainz_id,

        -- digital7_id: -1 already cleaned to NULL by Spark
        digital7_id,

        _ingested_at

    from source
    where artist_id is not null
)

select * from cleaned
