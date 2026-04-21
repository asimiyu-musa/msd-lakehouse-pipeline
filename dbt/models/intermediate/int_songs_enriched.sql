-- models/intermediate/int_songs_enriched.sql
-- Joins stg_dim_song with stg_dim_artist.
-- Adds all derived fields needed by the mart models.

with songs as (
    select * from {{ ref('stg_dim_song') }}
),

artists as (
    select * from {{ ref('stg_dim_artist') }}
),

enriched as (
    select
        -- song fields
        s.track_id,
        s.song_id,
        s.title,
        s.album,
        s.artist_id,
        s.artist_name,
        s.year,
        s.decade,
        s.tempo_bpm,
        s.loudness_db,
        s.duration_sec,
        s.musical_key,
        s.key_name,
        s.mode,
        s.mode_name,
        s.time_signature,
        s.song_hotness,
        s.artist_hotness,
        s.artist_familiarity,
        s.key_confidence,
        s.mode_confidence,
        s.time_sig_confidence,
        s.start_of_fade_out,
        s.end_of_fade_in,
        s._ingested_at,

        -- artist fields
        a.location          as artist_location,
        a.latitude          as artist_latitude,
        a.longitude         as artist_longitude,
        a.has_geo           as artist_has_geo,
        a.musicbrainz_id,

        -- derived: is the year known
        case
            when s.year is not null then true
            else false
        end as has_year,

        -- derived: era bucket for dashboard grouping
        case
            when s.decade is null    then 'Unknown'
            when s.decade < 1950     then 'Pre-1950'
            when s.decade between 1950 and 1959 then '1950s'
            when s.decade between 1960 and 1969 then '1960s'
            when s.decade between 1970 and 1979 then '1970s'
            when s.decade between 1980 and 1989 then '1980s'
            when s.decade between 1990 and 1999 then '1990s'
            when s.decade between 2000 and 2009 then '2000s'
            when s.decade >= 2010               then '2010s'
            else 'Unknown'
        end as era,

        -- derived: tempo bucket
        case
            when s.tempo_bpm is null        then 'Unknown'
            when s.tempo_bpm < 60           then 'Very slow (<60)'
            when s.tempo_bpm between 60  and 89  then 'Slow (60-89)'
            when s.tempo_bpm between 90  and 119 then 'Moderate (90-119)'
            when s.tempo_bpm between 120 and 149 then 'Fast (120-149)'
            when s.tempo_bpm >= 150         then 'Very fast (150+)'
            else 'Unknown'
        end as tempo_bucket

    from songs s
    left join artists a
        on s.artist_id = a.artist_id
)

select * from enriched
