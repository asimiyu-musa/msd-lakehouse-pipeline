"""
02_data_profiler.py
===================
Profiles numeric and string fields across a sample of .h5 files
from the extracted MSD subset. Aggregates real statistics across
many songs — null rates, value ranges, zero counts, array lengths.

Usage:
    python3 02_data_profiler.py \
        --data   ~/msd_data \
        --out    ~/exploration_output \
        --sample 1000
"""

import h5py
import numpy as np
import pandas as pd
import argparse
from pathlib import Path
from collections import defaultdict


# ─────────────────────────────────────────────────────────────
# Field definitions
# ─────────────────────────────────────────────────────────────

# (hdf5_path, friendly_name, zero_means_missing)
NUMERIC_FIELDS = [
    ("/analysis/songs/tempo",              "tempo",              True),
    ("/analysis/songs/loudness",           "loudness_db",        False),
    ("/analysis/songs/duration",           "duration_sec",       True),
    ("/analysis/songs/key",                "musical_key",        False),
    ("/analysis/songs/mode",               "mode",               False),
    ("/analysis/songs/time_signature",     "time_signature",     True),
    ("/analysis/songs/energy",             "energy",             False),
    ("/analysis/songs/danceability",       "danceability",       False),
    ("/analysis/songs/key_confidence",     "key_confidence",     False),
    ("/analysis/songs/mode_confidence",    "mode_confidence",    False),
    ("/analysis/songs/tempo_confidence",   "tempo_confidence",   False),
    ("/analysis/songs/start_of_fade_out",  "start_of_fade_out",  False),
    ("/analysis/songs/end_of_fade_in",     "end_of_fade_in",     False),
    ("/metadata/songs/song_hotttnesss",    "song_hotness",       False),
    ("/metadata/songs/artist_hotttnesss",  "artist_hotness",     False),
    ("/metadata/songs/artist_familiarity", "artist_familiarity", False),
    ("/metadata/songs/artist_latitude",    "artist_latitude",    False),
    ("/metadata/songs/artist_longitude",   "artist_longitude",   False),
    ("/metadata/songs/artist_7digitalid",  "digital7_id",        False),
    ("/musicbrainz/songs/year",            "year",               True),
]

STRING_FIELDS = [
    ("/metadata/songs/track_id",        "track_id"),
    ("/metadata/songs/song_id",         "song_id"),
    ("/metadata/songs/title",           "title"),
    ("/metadata/songs/release",         "album"),
    ("/metadata/songs/artist_name",     "artist_name"),
    ("/metadata/songs/artist_id",       "artist_id"),
    ("/metadata/songs/artist_location", "artist_location"),
    ("/metadata/songs/artist_mbid",     "artist_mbid"),
]

ARRAY_FIELDS = [
    "/analysis/segments_start",
    "/analysis/segments_loudness_max",
    "/analysis/segments_loudness_start",
    "/analysis/segments_pitches",
    "/analysis/segments_timbre",
    "/analysis/beats_start",
    "/analysis/bars_start",
    "/analysis/tatums_start",
    "/metadata/artist_terms",
    "/metadata/artist_terms_freq",
    "/metadata/artist_terms_weight",
    "/metadata/similar_artists",
]


# ─────────────────────────────────────────────────────────────
# Per-file reader
# ─────────────────────────────────────────────────────────────

def read_scalar(f, path):
    try:
        ds  = f[path]
        val = ds[0] if ds.shape and ds.shape[0] > 0 else ds[()]
        if isinstance(val, (bytes, np.bytes_)):
            return val.decode("utf-8", errors="replace").strip()
        if isinstance(val, np.generic):
            return val.item()
        return val
    except Exception:
        return None


def read_array_shape(f, path):
    try:
        return f[path].shape
    except KeyError:
        return None


# ─────────────────────────────────────────────────────────────
# Aggregator
# ─────────────────────────────────────────────────────────────

class Profiler:
    def __init__(self):
        self.num_values  = defaultdict(list)
        self.num_missing = defaultdict(int)
        self.str_values  = defaultdict(list)
        self.str_missing = defaultdict(int)
        self.arr_shapes  = defaultdict(list)
        self.n_files = 0

    def ingest(self, filepath):
        try:
            with h5py.File(filepath, "r") as f:
                self.n_files += 1

                for path, _, _ in NUMERIC_FIELDS:
                    val = read_scalar(f, path)
                    if val is None:
                        self.num_missing[path] += 1
                    else:
                        try:
                            self.num_values[path].append(float(val))
                        except (ValueError, TypeError):
                            self.num_missing[path] += 1

                for path, _ in STRING_FIELDS:
                    val = read_scalar(f, path)
                    if val is None or val == "":
                        self.str_missing[path] += 1
                        self.str_values[path].append("")
                    else:
                        self.str_values[path].append(str(val))

                for path in ARRAY_FIELDS:
                    shape = read_array_shape(f, path)
                    if shape is not None:
                        self.arr_shapes[path].append(shape)

        except Exception as e:
            print(f"\n  [WARN] Skipping {Path(filepath).name}: {e}")

    def numeric_profile(self):
        rows = []
        for path, fname, zero_is_null in NUMERIC_FIELDS:
            vals  = np.array(self.num_values.get(path, []), dtype=np.float64)
            n_miss = self.num_missing.get(path, 0)

            if len(vals) == 0:
                rows.append(dict(
                    hdf5_path=path, friendly_name=fname,
                    n_total=self.n_files, n_path_missing=n_miss,
                    n_nan=0, n_zero=0,
                    pct_missing="100%", pct_nan="n/a", pct_zero="n/a",
                    min="n/a", max="n/a", mean="n/a",
                    median="n/a", std="n/a", p5="n/a", p95="n/a",
                    n_unique=0, zero_means_null=zero_is_null,
                    flags="FIELD_MISSING",
                ))
                continue

            nan_mask  = np.isnan(vals)
            zero_mask = vals == 0.0
            valid     = vals[~nan_mask]
            pct_miss  = (n_miss + nan_mask.sum()) / self.n_files * 100

            flags = []
            if pct_miss > 50:   flags.append("HIGH_NULL")
            elif pct_miss > 10: flags.append("MOD_NULL")
            if zero_is_null and zero_mask.sum() / self.n_files > 0.3:
                flags.append("HIGH_ZERO_AS_NULL")
            if len(valid) and valid.min() < 0 and path in (
                "/analysis/songs/tempo",
                "/analysis/songs/duration",
                "/musicbrainz/songs/year",
            ):
                flags.append("UNEXPECTED_NEGATIVE")
            if len(valid) and valid.min() == valid.max():
                flags.append("CONSTANT")

            rows.append(dict(
                hdf5_path=path, friendly_name=fname,
                n_total=self.n_files,
                n_path_missing=int(n_miss),
                n_nan=int(nan_mask.sum()),
                n_zero=int(zero_mask.sum()),
                pct_missing=f"{pct_miss:.1f}%",
                pct_nan=f"{nan_mask.mean()*100:.1f}%",
                pct_zero=f"{zero_mask.mean()*100:.1f}%",
                min=round(float(valid.min()),4)           if len(valid) else "n/a",
                max=round(float(valid.max()),4)           if len(valid) else "n/a",
                mean=round(float(valid.mean()),4)         if len(valid) else "n/a",
                median=round(float(np.median(valid)),4)   if len(valid) else "n/a",
                std=round(float(valid.std()),4)           if len(valid) else "n/a",
                p5=round(float(np.percentile(valid,5)),4) if len(valid) else "n/a",
                p95=round(float(np.percentile(valid,95)),4) if len(valid) else "n/a",
                n_unique=int(pd.Series(valid).nunique()),
                zero_means_null=zero_is_null,
                flags=str(flags) if flags else "OK",
            ))
        return pd.DataFrame(rows)

    def string_profile(self):
        rows = []
        for path, fname in STRING_FIELDS:
            vals   = self.str_values.get(path, [])
            series = pd.Series(vals)
            n_miss = self.str_missing.get(path, 0)
            top5   = series[series != ""].value_counts().head(5).to_dict()
            rows.append(dict(
                hdf5_path=path, friendly_name=fname,
                n_total=self.n_files,
                n_empty=int(n_miss),
                pct_empty=f"{n_miss/self.n_files*100:.1f}%",
                n_unique=int(series[series != ""].nunique()),
                top_5_values=str(top5),
                sample=str(list(series[series != ""].unique()[:5])),
            ))
        return pd.DataFrame(rows)

    def array_profile(self):
        rows = []
        for path in ARRAY_FIELDS:
            shapes = self.arr_shapes.get(path, [])
            if not shapes:
                rows.append(dict(
                    hdf5_path=path, n_files_with_field=0,
                    min_len="n/a", max_len="n/a", mean_len="n/a",
                    note="FIELD_ABSENT",
                ))
                continue
            lengths = [s[0] if s else 0 for s in shapes]
            rows.append(dict(
                hdf5_path=path,
                n_files_with_field=len(shapes),
                min_len=int(min(lengths)),
                max_len=int(max(lengths)),
                mean_len=round(float(np.mean(lengths)), 1),
                note="needs explode" if max(lengths) > 1 else "scalar-like",
            ))
        return pd.DataFrame(rows)


# ─────────────────────────────────────────────────────────────
# Save and print
# ─────────────────────────────────────────────────────────────

def save_and_print(p, out):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)

    df_num = p.numeric_profile()
    df_str = p.string_profile()
    df_arr = p.array_profile()

    df_num.to_csv(out / "profile_numeric.csv",  index=False)
    df_str.to_csv(out / "profile_string.csv",   index=False)
    df_arr.to_csv(out / "profile_arrays.csv",   index=False)

    flagged = df_num[df_num["flags"] != "OK"]
    flagged.to_csv(out / "quality_flags.csv", index=False)

    year_vals = p.num_values.get("/musicbrainz/songs/year", [])
    if year_vals:
        yr = pd.Series([int(y) for y in year_vals if y > 0])
        yr_dist = yr.value_counts().sort_index().reset_index()
        yr_dist.columns = ["year", "song_count"]
        yr_dist.to_csv(out / "year_distribution.csv", index=False)

    rpt = out / "profile_report.txt"
    with open(rpt, "w") as f:
        f.write(f"Polyphonic-ETL — Data Profile ({p.n_files} songs)\n\n")
        f.write("=== NUMERIC FIELDS ===\n")
        cols = ["friendly_name","pct_missing","pct_nan","pct_zero",
                "min","max","mean","median","n_unique","flags"]
        f.write(df_num[cols].to_string(index=False))
        f.write("\n\n=== STRING FIELDS ===\n")
        f.write(df_str[["friendly_name","pct_empty","n_unique","sample"]].to_string(index=False))
        f.write("\n\n=== ARRAY FIELDS ===\n")
        f.write(df_arr.to_string(index=False))

    print(f"\n  [saved] profile_numeric.csv")
    print(f"  [saved] profile_string.csv")
    print(f"  [saved] profile_arrays.csv")
    print(f"  [saved] quality_flags.csv  ({len(flagged)} fields flagged)")
    print(f"  [saved] {rpt}")

    print("\n" + "="*72)
    print(f"  NUMERIC PROFILE  ({p.n_files} songs sampled)")
    print("="*72)
    cols = ["friendly_name","pct_missing","min","max","mean","flags"]
    print(df_num[cols].to_string(index=False))

    print("\n" + "="*72)
    print("  ARRAY FIELDS")
    print("="*72)
    print(df_arr.to_string(index=False))

    if year_vals:
        valid = [y for y in year_vals if y > 0]
        print(f"\n  Year coverage : {len(valid)/p.n_files*100:.1f}% of songs have year > 0")
        if valid:
            print(f"  Year range    : {int(min(valid))} - {int(max(valid))}")

    print(f"\n  Done. Next: run 03_schema_to_relational.py\n")


# ─────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data",   default="./msd_data")
    parser.add_argument("--out",    default="./exploration_output")
    parser.add_argument("--sample", type=int, default=1000)
    args = parser.parse_args()

    h5_files = sorted(Path(args.data).rglob("*.h5"))
    if not h5_files:
        print(f"\n  ERROR: No .h5 files under {args.data}\n")
        return

    sample = h5_files[:args.sample]
    print(f"\n  Profiling {len(sample):,} of {len(h5_files):,} songs\n")

    profiler = Profiler()
    for i, fp in enumerate(sample, 1):
        if i % 100 == 0 or i == len(sample):
            print(f"\r  [{i:>5}/{len(sample)}] ingesting...", end="", flush=True)
        profiler.ingest(fp)

    print()
    save_and_print(profiler, args.out)


if __name__ == "__main__":
    main()
