"""
03_schema_to_relational.py
===========================
Reads the profiler output and proposes a relational model.
Outputs BigQuery DDL and a cleaning rules document.

Usage:
    python3 03_schema_to_relational.py \
        --profile ~/exploration_output/profile_numeric.csv \
        --out     ~/exploration_output \
        --project msd-lakehouse-pipeline \
        --dataset polyphonic_raw
"""

import pandas as pd
import argparse
from pathlib import Path


# ─────────────────────────────────────────────────────────────
# Field map — HDF5 path → table.column
# ─────────────────────────────────────────────────────────────

FIELD_MAP = [
    # dim_song
    ("/metadata/songs/track_id",           "dim_song",      "track_id",           "STRING",  False, True,  "PK. Decode bytes."),
    ("/metadata/songs/song_id",            "dim_song",      "song_id",            "STRING",  True,  False, "Decode bytes."),
    ("/metadata/songs/title",              "dim_song",      "title",              "STRING",  True,  False, "Decode bytes. Strip whitespace."),
    ("/metadata/songs/release",            "dim_song",      "album",              "STRING",  True,  False, "Decode bytes."),
    ("/metadata/songs/artist_id",          "dim_song",      "artist_id",          "STRING",  True,  False, "FK to dim_artist."),
    ("/metadata/songs/artist_name",        "dim_song",      "artist_name",        "STRING",  True,  False, "Denorm copy."),
    ("/metadata/songs/song_hotttnesss",    "dim_song",      "song_hotness",       "FLOAT64", True,  False, "NaN to NULL. Clamp 0-1."),
    ("/metadata/songs/artist_hotttnesss",  "dim_song",      "artist_hotness",     "FLOAT64", True,  False, "NaN to NULL."),
    ("/metadata/songs/artist_familiarity", "dim_song",      "artist_familiarity", "FLOAT64", True,  False, "NaN to NULL."),
    ("/musicbrainz/songs/year",            "dim_song",      "year",               "INT64",   True,  False, "0 to NULL. Partition key."),
    ("/analysis/songs/tempo",              "dim_song",      "tempo_bpm",          "FLOAT64", True,  False, "0 to NULL."),
    ("/analysis/songs/loudness",           "dim_song",      "loudness_db",        "FLOAT64", True,  False, "Negative is valid."),
    ("/analysis/songs/duration",           "dim_song",      "duration_sec",       "FLOAT64", True,  False, "0 to NULL."),
    ("/analysis/songs/key",                "dim_song",      "musical_key",        "INT64",   True,  False, "-1 to NULL. 0=C to 11=B."),
    ("/analysis/songs/mode",               "dim_song",      "mode",               "INT64",   True,  False, "0=minor 1=major."),
    ("/analysis/songs/time_signature",     "dim_song",      "time_signature",     "INT64",   True,  False, "0 to NULL."),
    ("/analysis/songs/energy",             "dim_song",      "energy",             "FLOAT64", True,  False, "NaN to NULL."),
    ("/analysis/songs/danceability",       "dim_song",      "danceability",       "FLOAT64", True,  False, "NaN to NULL."),
    ("/analysis/songs/key_confidence",     "dim_song",      "key_confidence",     "FLOAT64", True,  False, "0-1."),
    ("/analysis/songs/mode_confidence",    "dim_song",      "mode_confidence",    "FLOAT64", True,  False, "0-1."),
    ("/analysis/songs/tempo_confidence",   "dim_song",      "tempo_confidence",   "FLOAT64", True,  False, "0-1."),
    ("/analysis/songs/start_of_fade_out",  "dim_song",      "start_of_fade_out",  "FLOAT64", True,  False, "Seconds."),
    ("/analysis/songs/end_of_fade_in",     "dim_song",      "end_of_fade_in",     "FLOAT64", True,  False, "Seconds."),

    # dim_artist
    ("/metadata/songs/artist_id",          "dim_artist",    "artist_id",          "STRING",  False, True,  "PK. Deduplicate across songs."),
    ("/metadata/songs/artist_name",        "dim_artist",    "artist_name",        "STRING",  True,  False, "Decode bytes."),
    ("/metadata/songs/artist_location",    "dim_artist",    "location",           "STRING",  True,  False, "Free text."),
    ("/metadata/songs/artist_latitude",    "dim_artist",    "latitude",           "FLOAT64", True,  False, "NaN to NULL."),
    ("/metadata/songs/artist_longitude",   "dim_artist",    "longitude",          "FLOAT64", True,  False, "NaN to NULL."),
    ("/metadata/songs/artist_hotttnesss",  "dim_artist",    "artist_hotness",     "FLOAT64", True,  False, "NaN to NULL."),
    ("/metadata/songs/artist_familiarity", "dim_artist",    "familiarity",        "FLOAT64", True,  False, "NaN to NULL."),
    ("/metadata/songs/artist_mbid",        "dim_artist",    "musicbrainz_id",     "STRING",  True,  False, "May be empty."),
    ("/metadata/songs/artist_7digitalid",  "dim_artist",    "digital7_id",        "INT64",   True,  False, "-1 to NULL."),

    # fact_song_tags
    ("/metadata/artist_terms",             "fact_song_tags","tag",                "STRING",  False, False, "Explode array. One row per artist x tag."),
    ("/metadata/artist_terms_freq",        "fact_song_tags","tag_frequency",      "FLOAT64", True,  False, "Parallel to artist_terms."),
    ("/metadata/artist_terms_weight",      "fact_song_tags","tag_weight",         "FLOAT64", True,  False, "Parallel to artist_terms."),

    # fact_segments (optional)
    ("/analysis/segments_start",           "fact_segments", "segment_start",      "FLOAT64", False, False, "Explode with index."),
    ("/analysis/segments_loudness_max",    "fact_segments", "loudness_max",       "FLOAT64", True,  False, "Parallel to segments_start."),
    ("/analysis/segments_loudness_start",  "fact_segments", "loudness_start",     "FLOAT64", True,  False, "Parallel to segments_start."),
]


DDL_TEMPLATE = """\
-- ============================================================
-- Polyphonic-ETL — BigQuery DDL
-- NOTE: Partition and clustering decisions are placeholders.
--       They will be confirmed after schema exploration output
--       is reviewed. Do not run this until then.
-- ============================================================

CREATE SCHEMA IF NOT EXISTS `{project}.{dataset}`;

CREATE TABLE IF NOT EXISTS `{project}.{dataset}.dim_song`
(
    track_id              STRING   NOT NULL,
    song_id               STRING,
    title                 STRING,
    album                 STRING,
    artist_id             STRING,
    artist_name           STRING,
    song_hotness          FLOAT64,
    artist_hotness        FLOAT64,
    artist_familiarity    FLOAT64,
    year                  INT64,
    tempo_bpm             FLOAT64,
    loudness_db           FLOAT64,
    duration_sec          FLOAT64,
    musical_key           INT64,
    mode                  INT64,
    time_signature        INT64,
    energy                FLOAT64,
    danceability          FLOAT64,
    key_confidence        FLOAT64,
    mode_confidence       FLOAT64,
    tempo_confidence      FLOAT64,
    start_of_fade_out     FLOAT64,
    end_of_fade_in        FLOAT64,
    _ingested_at          TIMESTAMP
)
-- PARTITION and CLUSTER to be decided after exploration
-- PARTITION BY RANGE_BUCKET(year, GENERATE_ARRAY(1920, 2013, 1))
-- CLUSTER BY artist_id, musical_key
OPTIONS (description = 'One row per song/track.');


CREATE TABLE IF NOT EXISTS `{project}.{dataset}.dim_artist`
(
    artist_id             STRING   NOT NULL,
    artist_name           STRING,
    location              STRING,
    latitude              FLOAT64,
    longitude             FLOAT64,
    artist_hotness        FLOAT64,
    familiarity           FLOAT64,
    musicbrainz_id        STRING,
    digital7_id           INT64,
    _ingested_at          TIMESTAMP
)
OPTIONS (description = 'One row per artist.');


CREATE TABLE IF NOT EXISTS `{project}.{dataset}.fact_song_tags`
(
    artist_id             STRING   NOT NULL,
    tag                   STRING   NOT NULL,
    tag_frequency         FLOAT64,
    tag_weight            FLOAT64,
    _ingested_at          TIMESTAMP
)
OPTIONS (description = 'Exploded genre tags. One row per artist x tag.');


-- Optional — skip in v1 if dashboard does not need segment detail
CREATE TABLE IF NOT EXISTS `{project}.{dataset}.fact_segments`
(
    track_id              STRING   NOT NULL,
    segment_index         INT64    NOT NULL,
    segment_start         FLOAT64,
    loudness_max          FLOAT64,
    loudness_start        FLOAT64,
    _ingested_at          TIMESTAMP
)
OPTIONS (description = 'Per-segment audio features. Large table — optional.');
"""


CLEANING_MD = """\
# Polyphonic-ETL — Cleaning Rules
Generated by 03_schema_to_relational.py.
To be implemented in the PySpark batch transform job.

## String fields
- Decode all byte strings with utf-8, errors=replace
- Strip whitespace
- Empty string after decode becomes None

## Sentinel values to NULL
| field          | sentinel | action   |
|----------------|----------|----------|
| year           | 0        | -> NULL  |
| tempo_bpm      | 0.0      | -> NULL  |
| duration_sec   | 0.0      | -> NULL  |
| time_signature | 0        | -> NULL  |
| musical_key    | -1       | -> NULL  |
| digital7_id    | -1       | -> NULL  |

## NaN to NULL
All float fields: NaN becomes NULL automatically when writing Parquet.

## Range clamping
| field              | valid range |
|--------------------|-------------|
| song_hotness       | 0.0 - 1.0   |
| artist_hotness     | 0.0 - 1.0   |
| artist_familiarity | 0.0 - 1.0   |
| energy             | 0.0 - 1.0   |
| danceability       | 0.0 - 1.0   |

## Deduplication
- dim_song: deduplicate on track_id
- dim_artist: group by artist_id, keep latest values

## Array explode (fact_song_tags)
For each artist_id, zip artist_terms + artist_terms_freq + artist_terms_weight.
One output row per tag. Skip empty tags.
"""


def build_markdown(df):
    lines = [
        "# Polyphonic-ETL — Relational Data Model", "",
        "Source: Million Song Dataset HDF5 (one file per song).", "",
        "| table | grain | partition | cluster |",
        "|---|---|---|---|",
        "| dim_song | 1 row / track | year (TBC) | artist_id, musical_key (TBC) |",
        "| dim_artist | 1 row / artist | none | artist_id |",
        "| fact_song_tags | 1 row / artist x tag | none | artist_id, tag |",
        "| fact_segments | 1 row / song x segment | optional | track_id |",
        "",
    ]
    for table, grp in df.groupby("table", sort=False):
        lines += [f"## `{table}`", ""]
        lines.append("| column | type | nullable | pk | note |")
        lines.append("|---|---|---|---|---|")
        for _, r in grp.iterrows():
            pk  = "YES" if r["pk"]       else ""
            nul = "YES" if r["nullable"] else "NO"
            lines.append(f"| `{r['column']}` | {r['sql_type']} | {nul} | {pk} | {r['note']} |")
        lines.append("")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile", default="./exploration_output/profile_numeric.csv")
    parser.add_argument("--out",     default="./exploration_output")
    parser.add_argument("--project", default="msd-lakehouse-pipeline")
    parser.add_argument("--dataset", default="polyphonic_raw")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    cols = ["hdf5_path","table","column","sql_type","nullable","pk","note"]
    df   = pd.DataFrame(FIELD_MAP, columns=cols)

    profile_csv = Path(args.profile)
    if profile_csv.exists():
        pf = pd.read_csv(profile_csv)[["hdf5_path","pct_missing","flags"]]
        df = df.merge(pf, on="hdf5_path", how="left")
        missing = df[df["pct_missing"].isna() & df["table"].isin(["dim_song","dim_artist"])]
        if len(missing):
            print(f"\n  WARNING: {len(missing)} mapped fields not found in profile:")
            for _, r in missing.iterrows():
                print(f"    {r['hdf5_path']}")
        else:
            print(f"\n  All mapped fields confirmed in profiler output.")
    else:
        print(f"\n  Note: {profile_csv} not found. Run 02_data_profiler.py first.")
        df["pct_missing"] = "unknown"
        df["flags"]       = "unknown"

    df.to_csv(out / "relational_model.csv", index=False)
    (out / "relational_model.md").write_text(build_markdown(df))
    (out / "create_tables.sql").write_text(
        DDL_TEMPLATE.format(project=args.project, dataset=args.dataset)
    )
    (out / "cleaning_rules.md").write_text(CLEANING_MD)

    print(f"  [saved] relational_model.csv")
    print(f"  [saved] relational_model.md")
    print(f"  [saved] create_tables.sql")
    print(f"  [saved] cleaning_rules.md")

    print("\n" + "="*60)
    print("  PROPOSED TABLES")
    print("="*60)
    for t, g in df.groupby("table", sort=False):
        pks = g[g["pk"]]["column"].tolist()
        print(f"  {t:<20} {len(g):>3} columns   pk={pks}")

    print("\n  Done.\n")


if __name__ == "__main__":
    main()
