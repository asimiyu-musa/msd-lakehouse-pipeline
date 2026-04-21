"""
spark_ingest.py
===============
Polyphonic-ETL — PySpark Ingestion Job

Reads all MSD .h5 files in parallel, extracts fields from compound
datasets, applies cleaning rules, writes Parquet to GCS, and loads
into BigQuery.

Confirmed compound access pattern:
    f['analysis/songs'][0]['tempo']
    f['metadata/songs'][0]['title']
    f['musicbrainz/songs'][0]['year']

Cleaning rules (confirmed from exploration of 1,000 songs):
    year = 0         → NULL
    tempo_bpm = 0    → NULL
    digital7_id = -1 → NULL
    musical_key = 0  → VALID (C major, not null)
    NaN              → NULL (handled by Parquet writer)
    bytes            → decode utf-8, strip, empty → NULL

Usage (on the VM):
    python3 ~/notebooks/spark_ingest.py \
        --data    ~/msd_data \
        --bucket  msd-lakehouse-pipeline-raw \
        --project msd-lakehouse-pipeline \
        --dataset polyphonic_raw \
        --sample  0

    --sample  number of files to process (0 = all files)
"""

import argparse
import math
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, FloatType, DoubleType,
    IntegerType, LongType, TimestampType
)


# ─────────────────────────────────────────────────────────────
# Spark session
# ─────────────────────────────────────────────────────────────

def create_spark(project, bucket):
    """
    Create a local-mode SparkSession configured for:
      - GCS access via the GCS connector
      - BigQuery writes via the Spark BQ connector
      - 8 vCPU / 24 GB driver memory (leaves 8 GB for OS)
    """
    spark_home = os.path.dirname(__import__("pyspark").__file__)
    jars_dir   = os.path.join(spark_home, "jars")

    # Connector jar paths — downloaded by setup step below
    gcs_jar = os.path.expanduser("~/jars/gcs-connector-hadoop3-latest.jar")
    bq_jar  = os.path.expanduser("~/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar")

    for jar in [gcs_jar, bq_jar]:
        if not os.path.exists(jar):
            raise FileNotFoundError(
                f"\n  Connector jar not found: {jar}"
                f"\n  Run the setup step first:\n"
                f"\n    mkdir -p ~/jars"
                f"\n    wget -O ~/jars/gcs-connector-hadoop3-latest.jar \\"
                f"\n      https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"
                f"\n    wget -O ~/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar \\"
                f"\n      https://github.com/GoogleCloudDataproc/spark-bigquery-connector/releases/download/0.36.1/spark-bigquery-with-dependencies_2.12-0.36.1.jar"
            )

    spark = (
        SparkSession.builder
        .appName("polyphonic-etl-ingest")
        .master("local[*]")

        # ── Memory ───────────────────────────────────────────
        .config("spark.driver.memory",          "24g")
        .config("spark.driver.maxResultSize",   "4g")

        # ── Connector jars ───────────────────────────────────
        .config("spark.jars", f"{gcs_jar},{bq_jar}")

        # ── GCS connector ────────────────────────────────────
        .config("spark.hadoop.fs.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS")
        .config("spark.hadoop.google.cloud.auth.service.account.enable", "true")
        .config("spark.hadoop.fs.gs.project.id", project)

        # ── BigQuery connector ───────────────────────────────
        .config("spark.bigquery.project",            project)
        .config("spark.bigquery.temporaryGcsBucket", bucket)

        # ── Serialization ────────────────────────────────────
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer")

        # ── Shuffle partitions ───────────────────────────────
        # 10,000 files → 8 partitions is plenty in local mode
        .config("spark.sql.shuffle.partitions",          "8")
        .config("spark.default.parallelism",             "8")

        # ── Parquet ──────────────────────────────────────────
        .config("spark.sql.parquet.compression.codec",   "snappy")
        .config("spark.sql.parquet.mergeSchema",         "false")

        # ── Adaptive query execution ─────────────────────────
        .config("spark.sql.adaptive.enabled",            "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark


# ─────────────────────────────────────────────────────────────
# HDF5 reader — runs on each Spark worker
# Must be self-contained (all imports inside function)
# ─────────────────────────────────────────────────────────────

def parse_h5_file(filepath):
    """
    Opens one .h5 file and returns a dict with all fields.
    Returns None if the file cannot be read.

    This function runs on Spark workers — every import must be
    inside the function body.
    """
    import h5py
    import numpy as np
    import math

    def decode(v):
        """Bytes → str. numpy scalar → python scalar."""
        if isinstance(v, (bytes, np.bytes_)):
            s = v.decode("utf-8", errors="replace").strip()
            return s if s else None
        if isinstance(v, np.generic):
            x = v.item()
            if isinstance(x, float) and math.isnan(x):
                return None
            return x
        return v if v != "" else None

    def get(row, field, sentinel=None):
        """
        Extract one field from a compound row.
        Applies sentinel → None conversion.
        """
        try:
            val = decode(row[field])
            if val == sentinel:
                return None
            return val
        except Exception:
            return None

    def get_float(row, field, sentinel=None):
        try:
            val = get(row, field, sentinel)
            if val is None:
                return None
            f = float(val)
            return None if math.isnan(f) else f
        except Exception:
            return None

    def get_int(row, field, sentinel=None):
        try:
            val = get(row, field, sentinel)
            if val is None:
                return None
            return int(val)
        except Exception:
            return None

    try:
        with h5py.File(filepath, "r") as f:
            a = f["analysis/songs"][0]    # analysis compound row
            m = f["metadata/songs"][0]    # metadata compound row
            mb = f["musicbrainz/songs"][0] # musicbrainz compound row

            # ── year: 0 → NULL ───────────────────────────────
            year_raw = get_int(mb, "year")
            year     = None if (year_raw is None or year_raw == 0) else year_raw

            # ── tempo: 0 → NULL ──────────────────────────────
            tempo_raw = get_float(a, "tempo")
            tempo     = None if (tempo_raw is not None and tempo_raw == 0.0) else tempo_raw

            # ── digital7_id: -1 → NULL ───────────────────────
            d7_raw = get_int(m, "artist_7digitalid")
            d7     = None if (d7_raw is not None and d7_raw == -1) else d7_raw

            # ── musical_key: 0 = C major, VALID — not null ───
            key = get_int(a, "key")

            # ── artist_terms array ────────────────────────────
            try:
                terms   = [t.decode("utf-8", errors="replace").strip()
                           for t in f["metadata/artist_terms"][:]]
                freqs   = f["metadata/artist_terms_freq"][:].tolist()
                weights = f["metadata/artist_terms_weight"][:].tolist()
                tags    = [
                    {"tag": t, "freq": float(fr), "weight": float(w)}
                    for t, fr, w in zip(terms, freqs, weights)
                    if t  # skip empty tags
                ]
            except Exception:
                tags = []

            artist_id = get(m, "artist_id")

            return {
                # dim_song fields
                "track_id":            get(a,  "track_id"),
                "song_id":             get(m,  "song_id"),
                "title":               get(m,  "title"),
                "album":               get(m,  "release"),
                "artist_id":           artist_id,
                "artist_name":         get(m,  "artist_name"),
                "song_hotness":        get_float(m, "song_hotttnesss"),
                "artist_hotness":      get_float(m, "artist_hotttnesss"),
                "artist_familiarity":  get_float(m, "artist_familiarity"),
                "year":                year,
                "tempo_bpm":           tempo,
                "loudness_db":         get_float(a, "loudness"),
                "duration_sec":        get_float(a, "duration"),
                "musical_key":         key,
                "mode":                get_int(a,  "mode"),
                "time_signature":      get_int(a,  "time_signature"),
                "key_confidence":      get_float(a, "key_confidence"),
                "mode_confidence":     get_float(a, "mode_confidence"),
                "time_sig_confidence": get_float(a, "time_signature_confidence"),
                "start_of_fade_out":   get_float(a, "start_of_fade_out"),
                "end_of_fade_in":      get_float(a, "end_of_fade_in"),
                # artist fields (for dim_artist dedup)
                "artist_location":     get(m,  "artist_location"),
                "artist_latitude":     get_float(m, "artist_latitude"),
                "artist_longitude":    get_float(m, "artist_longitude"),
                "musicbrainz_id":      get(m,  "artist_mbid"),
                "digital7_id":         d7,
                # tags (for fact_song_tags)
                "_tags":               tags,
            }

    except Exception as e:
        return None


# ─────────────────────────────────────────────────────────────
# Schema definitions
# ─────────────────────────────────────────────────────────────

DIM_SONG_SCHEMA = StructType([
    StructField("track_id",            StringType(),  False),
    StructField("song_id",             StringType(),  True),
    StructField("title",               StringType(),  True),
    StructField("album",               StringType(),  True),
    StructField("artist_id",           StringType(),  True),
    StructField("artist_name",         StringType(),  True),
    StructField("song_hotness",        DoubleType(),  True),
    StructField("artist_hotness",      DoubleType(),  True),
    StructField("artist_familiarity",  DoubleType(),  True),
    StructField("year",                IntegerType(), True),
    StructField("tempo_bpm",           DoubleType(),  True),
    StructField("loudness_db",         DoubleType(),  True),
    StructField("duration_sec",        DoubleType(),  True),
    StructField("musical_key",         IntegerType(), True),
    StructField("mode",                IntegerType(), True),
    StructField("time_signature",      IntegerType(), True),
    StructField("key_confidence",      DoubleType(),  True),
    StructField("mode_confidence",     DoubleType(),  True),
    StructField("time_sig_confidence", DoubleType(),  True),
    StructField("start_of_fade_out",   DoubleType(),  True),
    StructField("end_of_fade_in",      DoubleType(),  True),
    StructField("_ingested_at",        TimestampType(),True),
])

DIM_ARTIST_SCHEMA = StructType([
    StructField("artist_id",       StringType(),  False),
    StructField("artist_name",     StringType(),  True),
    StructField("location",        StringType(),  True),
    StructField("latitude",        DoubleType(),  True),
    StructField("longitude",       DoubleType(),  True),
    StructField("artist_hotness",  DoubleType(),  True),
    StructField("familiarity",     DoubleType(),  True),
    StructField("musicbrainz_id",  StringType(),  True),
    StructField("digital7_id",     LongType(),    True),
    StructField("_ingested_at",    TimestampType(),True),
])

FACT_TAGS_SCHEMA = StructType([
    StructField("artist_id",     StringType(),  False),
    StructField("tag",           StringType(),  False),
    StructField("tag_frequency", DoubleType(),  True),
    StructField("tag_weight",    DoubleType(),  True),
    StructField("_ingested_at",  TimestampType(),True),
])


# ─────────────────────────────────────────────────────────────
# Build DataFrames
# ─────────────────────────────────────────────────────────────

def build_dataframes(spark, records_rdd, ingested_at):
    """
    Takes the parsed records RDD and builds three clean DataFrames.
    """

    # ── dim_song ──────────────────────────────────────────────
    def to_song_row(r):
        return Row(
            track_id            = r["track_id"],
            song_id             = r["song_id"],
            title               = r["title"],
            album               = r["album"],
            artist_id           = r["artist_id"],
            artist_name         = r["artist_name"],
            song_hotness        = r["song_hotness"],
            artist_hotness      = r["artist_hotness"],
            artist_familiarity  = r["artist_familiarity"],
            year                = r["year"],
            tempo_bpm           = r["tempo_bpm"],
            loudness_db         = r["loudness_db"],
            duration_sec        = r["duration_sec"],
            musical_key         = r["musical_key"],
            mode                = r["mode"],
            time_signature      = r["time_signature"],
            key_confidence      = r["key_confidence"],
            mode_confidence     = r["mode_confidence"],
            time_sig_confidence = r["time_sig_confidence"],
            start_of_fade_out   = r["start_of_fade_out"],
            end_of_fade_in      = r["end_of_fade_in"],
            _ingested_at        = ingested_at,
        )

    dim_song = spark.createDataFrame(
        records_rdd.map(to_song_row),
        schema=DIM_SONG_SCHEMA
    ).dropDuplicates(["track_id"])

    # ── dim_artist ────────────────────────────────────────────
    def to_artist_row(r):
        return Row(
            artist_id      = r["artist_id"],
            artist_name    = r["artist_name"],
            location       = r["artist_location"],
            latitude       = r["artist_latitude"],
            longitude      = r["artist_longitude"],
            artist_hotness = r["artist_hotness"],
            familiarity    = r["artist_familiarity"],
            musicbrainz_id = r["musicbrainz_id"],
            digital7_id    = r["digital7_id"],
            _ingested_at   = ingested_at,
        )

    dim_artist = spark.createDataFrame(
        records_rdd
            .filter(lambda r: r["artist_id"] is not None)
            .map(to_artist_row),
        schema=DIM_ARTIST_SCHEMA
    ).dropDuplicates(["artist_id"])

    # ── fact_song_tags ────────────────────────────────────────
    def to_tag_rows(r):
        artist_id = r["artist_id"]
        if not artist_id:
            return []
        return [
            Row(
                artist_id     = artist_id,
                tag           = t["tag"],
                tag_frequency = t["freq"],
                tag_weight    = t["weight"],
                _ingested_at  = ingested_at,
            )
            for t in r["_tags"]
        ]

    fact_song_tags = spark.createDataFrame(
        records_rdd.flatMap(to_tag_rows),
        schema=FACT_TAGS_SCHEMA
    ).dropDuplicates(["artist_id", "tag"])

    return dim_song, dim_artist, fact_song_tags


# ─────────────────────────────────────────────────────────────
# Write to GCS (Parquet) and BigQuery
# ─────────────────────────────────────────────────────────────

def write_table(df, table_name, gcs_path, bq_table, partition_by=None):
    """Write a DataFrame to GCS as Parquet then load into BigQuery."""

    print(f"\n  Writing {table_name}...")
    print(f"    Rows    : {df.count():,}")
    print(f"    GCS     : {gcs_path}")
    print(f"    BQ table: {bq_table}")

    # Write Parquet to GCS
    writer = df.write.mode("overwrite").format("parquet")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(gcs_path)
    print(f"    Parquet written.")

    # Load into BigQuery
    (
        df.write
        .format("bigquery")
        .option("table",          bq_table)
        .option("writeDisposition","WRITE_TRUNCATE")
        .option("createDisposition","CREATE_NEVER")
        .option("temporaryGcsBucket", "msd-lakehouse-pipeline-raw")
        .mode("overwrite")
        .save()
    )
    print(f"    BigQuery loaded.")


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data",    default=os.path.expanduser("~/msd_data"),
                        help="Root directory of extracted .h5 files")
    parser.add_argument("--bucket",  default="msd-lakehouse-pipeline-raw",
                        help="GCS bucket name (no gs:// prefix)")
    parser.add_argument("--project", default="msd-lakehouse-pipeline",
                        help="GCP project ID")
    parser.add_argument("--dataset", default="polyphonic_raw",
                        help="BigQuery dataset name")
    parser.add_argument("--sample",  type=int, default=0,
                        help="Number of files to process (0 = all)")
    args = parser.parse_args()

    # ── Find files ────────────────────────────────────────────
    h5_files = sorted(Path(args.data).rglob("*.h5"))
    if not h5_files:
        print(f"\n  ERROR: No .h5 files found under {args.data}\n")
        return

    if args.sample > 0:
        h5_files = h5_files[:args.sample]

    print(f"\n  {'='*60}")
    print(f"  Polyphonic-ETL — Spark Ingestion Job")
    print(f"  {'='*60}")
    print(f"  Files to process : {len(h5_files):,}")
    print(f"  GCS bucket       : gs://{args.bucket}")
    print(f"  BigQuery dataset : {args.project}.{args.dataset}")
    print(f"  {'='*60}\n")

    # ── Start Spark ───────────────────────────────────────────
    spark = create_spark(args.project, args.bucket)
    sc    = spark.sparkContext
    ingested_at = datetime.now(timezone.utc)

    # ── Parse files in parallel ───────────────────────────────
    print("  Parsing .h5 files in parallel...")
    paths_rdd   = sc.parallelize([str(f) for f in h5_files], numSlices=8)
    records_rdd = (
        paths_rdd
        .map(parse_h5_file)
        .filter(lambda r: r is not None and r.get("track_id") is not None)
        .cache()
    )

    total = records_rdd.count()
    print(f"  Successfully parsed: {total:,} songs\n")

    # ── Build DataFrames ──────────────────────────────────────
    print("  Building DataFrames...")
    dim_song, dim_artist, fact_song_tags = build_dataframes(
        spark, records_rdd, ingested_at
    )

    # ── GCS paths ─────────────────────────────────────────────
    base = f"gs://{args.bucket}/parquet"
    bq   = f"{args.project}.{args.dataset}"

    # ── Write tables ──────────────────────────────────────────
    write_table(
        dim_song,
        "dim_song",
        f"{base}/dim_song",
        f"{bq}.dim_song",
        partition_by="year",
    )

    write_table(
        dim_artist,
        "dim_artist",
        f"{base}/dim_artist",
        f"{bq}.dim_artist",
    )

    write_table(
        fact_song_tags,
        "fact_song_tags",
        f"{base}/fact_song_tags",
        f"{bq}.fact_song_tags",
    )

    # ── Final summary ─────────────────────────────────────────
    print(f"\n  {'='*60}")
    print(f"  Ingestion complete")
    print(f"  {'='*60}")
    print(f"  dim_song       : {dim_song.count():,} rows")
    print(f"  dim_artist     : {dim_artist.count():,} rows")
    print(f"  fact_song_tags : {fact_song_tags.count():,} rows")
    print(f"  {'='*60}\n")

    spark.stop()


if __name__ == "__main__":
    main()
