-- models/marts/mart_songs_by_year.sql
-- Dashboard tile 1: Songs released per year.
-- Shows the temporal distribution of recorded music from 1927 to 2010.
-- Materialized as a table for fast dashboard queries.

with songs as (
    select * from {{ ref('int_songs_enriched') }}
    where year is not null
),

by_year as (
    select
        year,
        decade,
        era,
        count(track_id)                         as song_count,
        count(distinct artist_id)               as artist_count,
        round(avg(tempo_bpm), 2)                as avg_tempo_bpm,
        round(avg(loudness_db), 2)              as avg_loudness_db,
        round(avg(duration_sec) / 60, 2)        as avg_duration_min,
        round(avg(song_hotness), 4)             as avg_song_hotness,
        round(avg(artist_familiarity), 4)       as avg_artist_familiarity,
        countif(mode = 1)                       as major_key_count,
        countif(mode = 0)                       as minor_key_count,
        round(
            safe_divide(
                countif(mode = 1),
                count(track_id)
            ) * 100, 1
        )                                       as pct_major_key

    from songs
    group by year, decade, era
)

select * from by_year
order by year
