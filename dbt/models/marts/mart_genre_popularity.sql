-- models/marts/mart_genre_popularity.sql
-- Supporting mart: top genres by song count and average metrics.
-- Used as a supporting chart on the dashboard.

with tags as (
    select * from {{ ref('stg_fact_song_tags') }}
),

songs as (
    select
        artist_id,
        track_id,
        song_hotness,
        artist_familiarity,
        year,
        decade
    from {{ ref('int_songs_enriched') }}
),

-- join tags to songs via artist_id
tag_songs as (
    select
        t.tag,
        t.tag_weight,
        s.track_id,
        s.song_hotness,
        s.artist_familiarity,
        s.year,
        s.decade
    from tags t
    inner join songs s
        on t.artist_id = s.artist_id
),

by_genre as (
    select
        tag                                         as genre,
        count(distinct track_id)                    as song_count,
        round(avg(tag_weight), 4)                   as avg_tag_weight,
        round(avg(song_hotness), 4)                 as avg_song_hotness,
        round(avg(artist_familiarity), 4)           as avg_artist_familiarity,
        min(year)                                   as earliest_year,
        max(year)                                   as latest_year

    from tag_songs
    group by tag
    having count(distinct track_id) >= 5
),

with_rank as (
    select
        *,
        row_number() over (order by song_count desc) as genre_rank
    from by_genre
)

select * from with_rank
order by song_count desc
limit 50
