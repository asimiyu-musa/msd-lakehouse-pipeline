-- models/intermediate/int_artist_tags.sql
-- Aggregates genre tags per artist.
-- Ranks tags by weight so we can pick the top genre per artist.

with tags as (
    select * from {{ ref('stg_fact_song_tags') }}
),

artists as (
    select * from {{ ref('stg_dim_artist') }}
),

tag_ranked as (
    select
        t.artist_id,
        a.artist_name,
        t.tag,
        t.tag_frequency,
        t.tag_weight,
        row_number() over (
            partition by t.artist_id
            order by t.tag_weight desc
        ) as tag_rank
    from tags t
    left join artists a
        on t.artist_id = a.artist_id
),

aggregated as (
    select
        artist_id,
        artist_name,
        -- top genre for this artist (highest weight tag)
        max(case when tag_rank = 1 then tag end) as primary_genre,
        -- total number of tags
        count(tag) as tag_count,
        -- all tags as a comma-separated string (for display)
        string_agg(tag, ', ' order by tag_weight desc limit 10) as top_tags
    from tag_ranked
    group by artist_id, artist_name
)

select * from aggregated
