-- models/staging/stg_dim_song.sql
-- Thin view over the raw dim_song table.
-- Applies key name mapping and decade calculation.
-- No business logic here — just clean field definitions.

with source as (
    select * from {{ source('polyphonic_raw', 'dim_song') }}
),

cleaned as (
    select
        track_id,
        song_id,
        title,
        album,
        artist_id,
        artist_name,

        -- hotness: already NULL where missing from Spark job
        song_hotness,
        artist_hotness,
        artist_familiarity,

        -- year: already NULL where 0 from Spark job
        year,

        -- derive decade from year
        case
            when year is not null
            then cast(floor(year / 10) * 10 as int64)
            else null
        end as decade,

        -- tempo: already NULL where 0 from Spark job
        tempo_bpm,

        -- loudness: negative is valid
        loudness_db,
        duration_sec,

        -- musical_key: map integer to note name
        -- 0 = C major (valid, NOT null)
        musical_key,
        case musical_key
            when 0  then 'C'
            when 1  then 'C#'
            when 2  then 'D'
            when 3  then 'D#'
            when 4  then 'E'
            when 5  then 'F'
            when 6  then 'F#'
            when 7  then 'G'
            when 8  then 'G#'
            when 9  then 'A'
            when 10 then 'A#'
            when 11 then 'B'
            else null
        end as key_name,

        -- mode: map to label
        mode,
        case mode
            when 0 then 'minor'
            when 1 then 'major'
            else null
        end as mode_name,

        time_signature,
        key_confidence,
        mode_confidence,
        time_sig_confidence,
        start_of_fade_out,
        end_of_fade_in,
        _ingested_at

    from source
    where track_id is not null
)

select * from cleaned
