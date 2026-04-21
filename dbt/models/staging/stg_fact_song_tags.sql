-- models/staging/stg_fact_song_tags.sql
-- Thin view over the raw fact_song_tags table.

with source as (
    select * from {{ source('polyphonic_raw', 'fact_song_tags') }}
),

cleaned as (
    select
        artist_id,
        tag,
        tag_frequency,
        tag_weight,
        _ingested_at

    from source
    where
        artist_id is not null
        and tag is not null
        and tag != ''
)

select * from cleaned
