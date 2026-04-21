# ============================================================
# modules/bigquery/main.tf
#
# Creates the BigQuery dataset and all four tables.
# Schema confirmed from exploration of 1,000 MSD subset songs.
#
# Tables:
#   dim_song        partitioned by year, clustered by artist_id + musical_key
#   dim_artist      clustered by artist_id
#   fact_song_tags  clustered by artist_id + tag
#   fact_segments   optional — created but not loaded in v1
# ============================================================

variable "project_id"       {}
variable "region"           {}
variable "sa_explore_email" {}

# ── Dataset ───────────────────────────────────────────────────

resource "google_bigquery_dataset" "polyphonic_raw" {
  project                    = var.project_id
  dataset_id                 = "polyphonic_raw"
  friendly_name              = "Polyphonic ETL — Raw Layer"
  description                = "Raw tables loaded from MSD HDF5 files via PySpark. Schema confirmed from 1,000-song exploration."
  location                   = var.region
  delete_contents_on_destroy = false

  labels = {
    project     = "polyphonic-etl"
    environment = "exploration"
    phase       = "2"
  }
}

# Give the service account access to the dataset
resource "google_bigquery_dataset_iam_member" "sa_editor" {
  project    = var.project_id
  dataset_id = google_bigquery_dataset.polyphonic_raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.sa_explore_email}"
}

# ── dim_song ──────────────────────────────────────────────────

resource "google_bigquery_table" "dim_song" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.polyphonic_raw.dataset_id
  table_id            = "dim_song"
  deletion_protection = false

  description = "One row per song/track. Partitioned by year (1920-2010). musical_key=0 is C major, NOT null."

  range_partitioning {
    field = "year"
    range {
      start    = 1920
      end      = 2011
      interval = 1
    }
  }

  clustering = ["artist_id", "musical_key"]

  schema = jsonencode([
    { name = "track_id",           type = "STRING",    mode = "REQUIRED", description = "Echo Nest track ID. Primary key." },
    { name = "song_id",            type = "STRING",    mode = "NULLABLE", description = "Echo Nest song ID." },
    { name = "title",              type = "STRING",    mode = "NULLABLE", description = "Song title." },
    { name = "album",              type = "STRING",    mode = "NULLABLE", description = "Album / release name." },
    { name = "artist_id",          type = "STRING",    mode = "NULLABLE", description = "FK to dim_artist." },
    { name = "artist_name",        type = "STRING",    mode = "NULLABLE", description = "Denormalised artist name." },
    { name = "song_hotness",       type = "FLOAT64",   mode = "NULLABLE", description = "0-1 popularity score. 43.8% NULL." },
    { name = "artist_hotness",     type = "FLOAT64",   mode = "NULLABLE", description = "0-1 artist popularity." },
    { name = "artist_familiarity", type = "FLOAT64",   mode = "NULLABLE", description = "0-1 familiarity score." },
    { name = "year",               type = "INT64",     mode = "NULLABLE", description = "Release year. NULL when 0 in source. 51.3% NULL. Partition key." },
    { name = "tempo_bpm",          type = "FLOAT64",   mode = "NULLABLE", description = "Tempo in BPM. NULL when 0." },
    { name = "loudness_db",        type = "FLOAT64",   mode = "NULLABLE", description = "Average loudness in dB. Negative is valid." },
    { name = "duration_sec",       type = "FLOAT64",   mode = "NULLABLE", description = "Track length in seconds." },
    { name = "musical_key",        type = "INT64",     mode = "NULLABLE", description = "0=C 1=C# 2=D ... 11=B. 0 is C major NOT null." },
    { name = "mode",               type = "INT64",     mode = "NULLABLE", description = "0=minor 1=major." },
    { name = "time_signature",     type = "INT64",     mode = "NULLABLE", description = "Beats per bar. Range 1-7." },
    { name = "key_confidence",     type = "FLOAT64",   mode = "NULLABLE", description = "0-1 confidence in key detection." },
    { name = "mode_confidence",    type = "FLOAT64",   mode = "NULLABLE", description = "0-1 confidence in mode detection." },
    { name = "time_sig_confidence",type = "FLOAT64",   mode = "NULLABLE", description = "0-1 confidence in time signature." },
    { name = "start_of_fade_out",  type = "FLOAT64",   mode = "NULLABLE", description = "Fade out start in seconds." },
    { name = "end_of_fade_in",     type = "FLOAT64",   mode = "NULLABLE", description = "Fade in end in seconds. 0 means song starts immediately." },
    { name = "_ingested_at",       type = "TIMESTAMP", mode = "NULLABLE", description = "Pipeline load timestamp." }
  ])

  labels = {
    project = "polyphonic-etl"
    phase   = "2"
  }
}

# ── dim_artist ────────────────────────────────────────────────

resource "google_bigquery_table" "dim_artist" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.polyphonic_raw.dataset_id
  table_id            = "dim_artist"
  deletion_protection = false

  description = "One row per unique artist. Deduplicated from dim_song in Spark."

  clustering = ["artist_id"]

  schema = jsonencode([
    { name = "artist_id",      type = "STRING",    mode = "REQUIRED", description = "Echo Nest artist ID. Primary key." },
    { name = "artist_name",    type = "STRING",    mode = "NULLABLE", description = "Artist name." },
    { name = "location",       type = "STRING",    mode = "NULLABLE", description = "Free text location. 41.3% empty." },
    { name = "latitude",       type = "FLOAT64",   mode = "NULLABLE", description = "Latitude. 61.7% NULL." },
    { name = "longitude",      type = "FLOAT64",   mode = "NULLABLE", description = "Longitude. 61.7% NULL." },
    { name = "artist_hotness", type = "FLOAT64",   mode = "NULLABLE", description = "0-1 artist popularity." },
    { name = "familiarity",    type = "FLOAT64",   mode = "NULLABLE", description = "0-1 familiarity score." },
    { name = "musicbrainz_id", type = "STRING",    mode = "NULLABLE", description = "MusicBrainz UUID. 5.4% empty." },
    { name = "digital7_id",    type = "INT64",     mode = "NULLABLE", description = "7digital ID. -1 in source cleaned to NULL." },
    { name = "_ingested_at",   type = "TIMESTAMP", mode = "NULLABLE", description = "Pipeline load timestamp." }
  ])

  labels = {
    project = "polyphonic-etl"
    phase   = "2"
  }
}

# ── fact_song_tags ────────────────────────────────────────────

resource "google_bigquery_table" "fact_song_tags" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.polyphonic_raw.dataset_id
  table_id            = "fact_song_tags"
  deletion_protection = false

  description = "Exploded genre tags. One row per artist x tag. 100% of songs have tags. Avg 27.5 tags per artist."

  clustering = ["artist_id", "tag"]

  schema = jsonencode([
    { name = "artist_id",     type = "STRING",    mode = "REQUIRED", description = "FK to dim_artist." },
    { name = "tag",           type = "STRING",    mode = "REQUIRED", description = "Genre or style term e.g. rock, hip hop." },
    { name = "tag_frequency", type = "FLOAT64",   mode = "NULLABLE", description = "Term frequency for this artist." },
    { name = "tag_weight",    type = "FLOAT64",   mode = "NULLABLE", description = "Term weight for this artist." },
    { name = "_ingested_at",  type = "TIMESTAMP", mode = "NULLABLE", description = "Pipeline load timestamp." }
  ])

  labels = {
    project = "polyphonic-etl"
    phase   = "2"
  }
}

# ── fact_segments (optional — created but not loaded in v1) ───

resource "google_bigquery_table" "fact_segments" {
  project             = var.project_id
  dataset_id          = google_bigquery_dataset.polyphonic_raw.dataset_id
  table_id            = "fact_segments"
  deletion_protection = false

  description = "Per-segment audio features. Avg 846 segments per song. Very large — not loaded in v1."

  range_partitioning {
    field = "segment_index"
    range {
      start    = 0
      end      = 5000
      interval = 100
    }
  }

  clustering = ["track_id"]

  schema = jsonencode([
    { name = "track_id",       type = "STRING",    mode = "REQUIRED", description = "FK to dim_song." },
    { name = "segment_index",  type = "INT64",     mode = "REQUIRED", description = "Position of segment within the song." },
    { name = "segment_start",  type = "FLOAT64",   mode = "NULLABLE", description = "Segment start time in seconds." },
    { name = "loudness_max",   type = "FLOAT64",   mode = "NULLABLE", description = "Peak loudness in segment (dB)." },
    { name = "loudness_start", type = "FLOAT64",   mode = "NULLABLE", description = "Loudness at segment start (dB)." },
    { name = "_ingested_at",   type = "TIMESTAMP", mode = "NULLABLE", description = "Pipeline load timestamp." }
  ])

  labels = {
    project = "polyphonic-etl"
    phase   = "2"
  }
}

# ── Outputs ───────────────────────────────────────────────────

output "dataset_id" {
  value = google_bigquery_dataset.polyphonic_raw.dataset_id
}

output "dataset_url" {
  value = "https://console.cloud.google.com/bigquery?project=${var.project_id}&ws=!1m4!1m3!3m2!1s${var.project_id}!2s${google_bigquery_dataset.polyphonic_raw.dataset_id}"
}
