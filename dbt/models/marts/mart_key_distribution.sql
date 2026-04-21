-- models/marts/mart_key_distribution.sql
-- Dashboard tile 2: Distribution of songs across musical keys and modes.
-- Shows which keys and modes dominate recorded music.
-- Materialized as a table for fast dashboard queries.

with songs as (
    select * from {{ ref('int_songs_enriched') }}
    where musical_key is not null
),

by_key as (
    select
        musical_key,
        key_name,
        mode,
        mode_name,
        -- combined label e.g. "C major", "A minor"
        concat(key_name, ' ', mode_name)        as key_mode_label,
        count(track_id)                         as song_count,
        count(distinct artist_id)               as artist_count,
        round(avg(tempo_bpm), 2)                as avg_tempo_bpm,
        round(avg(loudness_db), 2)              as avg_loudness_db,
        round(avg(song_hotness), 4)             as avg_song_hotness,
        round(avg(key_confidence), 4)           as avg_key_confidence

    from songs
    group by musical_key, key_name, mode, mode_name
),

with_totals as (
    select
        *,
        sum(song_count) over ()                 as total_songs,
        round(
            safe_divide(song_count, sum(song_count) over ()) * 100,
            2
        )                                       as pct_of_total
    from by_key
)

select * from with_totals
order by song_count desc
