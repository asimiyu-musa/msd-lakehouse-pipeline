"""
01_schema_walker.py
===================
Walks the HDF5 file structure across a sample of .h5 files
from the already-extracted MSD subset and reports every field,
dtype, shape, and sample values.

Usage:
    python3 01_schema_walker.py \
        --data   ~/msd_data \
        --out    ~/exploration_output \
        --sample 50
"""

import h5py
import numpy as np
import pandas as pd
import argparse
from pathlib import Path
from collections import defaultdict


# ─────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────

def dtype_label(ds):
    dt = ds.dtype
    if dt.kind == "S":
        return f"bytes_str(maxlen={dt.itemsize})"
    if dt.kind == "U":
        return f"unicode(maxlen={dt.itemsize})"
    if dt.kind in ("i", "u"):
        return f"int{dt.itemsize * 8}"
    if dt.kind == "f":
        return f"float{dt.itemsize * 8}"
    if dt.kind == "V" and dt.fields:
        return f"compound{list(dt.fields.keys())}"
    return str(dt)


def decode(v):
    if isinstance(v, (bytes, np.bytes_)):
        return v.decode("utf-8", errors="replace").strip()
    if isinstance(v, np.generic):
        return v.item()
    return v


def safe_sample(ds, n=3):
    try:
        if ds.shape == ():
            return [decode(ds[()])]
        if len(ds.shape) == 1:
            raw = ds[:min(n, ds.shape[0])]
        else:
            raw = ds[0, :min(n, ds.shape[-1])] if ds.shape[0] > 0 else []
        return [decode(v) for v in np.array(raw).flat]
    except Exception as e:
        return [f"<err:{e}>"]


def walk_file(filepath):
    result = {}
    try:
        with h5py.File(filepath, "r") as f:
            def visitor(name, obj):
                if isinstance(obj, h5py.Dataset):
                    if obj.dtype.kind == "V":
                        return
                    result[f"/{name}"] = {
                        "dtype":  dtype_label(obj),
                        "shape":  obj.shape,
                        "ndim":   len(obj.shape),
                        "sample": safe_sample(obj),
                    }
            f.visititems(visitor)
    except Exception as e:
        print(f"\n  [WARN] Could not open {Path(filepath).name}: {e}")
    return result


# ─────────────────────────────────────────────────────────────
# Schema aggregator
# ─────────────────────────────────────────────────────────────

def build_schema(h5_files, sample_n):
    sample_files = h5_files[:sample_n]
    print(f"\n  Walking schema across {len(sample_files)} files...\n")

    path_info = defaultdict(lambda: {
        "dtypes":  set(),
        "shapes":  [],
        "samples": [],
        "seen_in": 0,
    })

    for i, fp in enumerate(sample_files, 1):
        print(f"\r  [{i:>4}/{len(sample_files)}] {Path(fp).name}", end="", flush=True)
        for path, meta in walk_file(fp).items():
            pi = path_info[path]
            pi["dtypes"].add(meta["dtype"])
            pi["shapes"].append(meta["shape"])
            if len(pi["samples"]) < 5:
                pi["samples"].extend(meta["sample"])
            pi["seen_in"] += 1

    print()

    rows = []
    for path, pi in sorted(path_info.items()):
        parts = path.rsplit("/", 1)
        group = parts[0] if len(parts) > 1 else "/"
        field = parts[1] if len(parts) > 1 else path

        shapes = pi["shapes"]
        ndims  = [len(s) for s in shapes]
        ndim   = max(set(ndims), key=ndims.count)

        if ndim == 0:
            shape_pat = "scalar"
        elif ndim == 1:
            lengths = [s[0] for s in shapes if len(s) == 1]
            shape_pat = f"({min(lengths)}-{max(lengths)},)" if lengths else "(n,)"
        else:
            shape_pat = f"({ndim}-D array)"

        rows.append({
            "path":          path,
            "group":         group,
            "field":         field,
            "dtype":         " | ".join(sorted(pi["dtypes"])),
            "shape_pattern": shape_pat,
            "ndim":          ndim,
            "files_seen":    pi["seen_in"],
            "files_total":   len(sample_files),
            "coverage_pct":  f"{pi['seen_in']/len(sample_files)*100:.0f}%",
            "sample_values": str(pi["samples"][:5]),
        })

    return pd.DataFrame(rows)


# ─────────────────────────────────────────────────────────────
# Save and print
# ─────────────────────────────────────────────────────────────

def save_and_print(df, out, h5_files):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)

    df.to_csv(out / "schema_fields.csv", index=False)

    inv = pd.DataFrame({"filepath": [str(f) for f in h5_files]})
    inv.to_csv(out / "file_inventory.csv", index=False)

    txt_path = out / "schema_report.txt"
    with open(txt_path, "w") as f:
        f.write("=== FIELDS PER GROUP ===\n")
        grp = df.groupby("group").size().reset_index(name="n_fields")
        f.write(grp.to_string(index=False))
        f.write("\n\n")

        scalars = df[df["ndim"] <= 1]
        arrays  = df[df["ndim"] > 1]

        f.write("=== SCALAR / 1-D FIELDS ===\n")
        f.write(scalars[["path","dtype","shape_pattern","coverage_pct","sample_values"]].to_string(index=False))
        f.write("\n\n")

        f.write("=== MULTI-DIMENSIONAL ARRAYS ===\n")
        f.write(arrays[["path","dtype","shape_pattern","coverage_pct"]].to_string(index=False))

    print(f"\n  [saved] {out}/schema_fields.csv")
    print(f"  [saved] {out}/file_inventory.csv")
    print(f"  [saved] {txt_path}")

    print("\n" + "="*70)
    print("  GROUPS FOUND")
    print("="*70)
    for _, row in df.groupby("group").size().reset_index(name="n").iterrows():
        print(f"  {row['group']:<50}  {row['n']:>3} fields")

    scalars = df[df["ndim"] <= 1]
    arrays  = df[df["ndim"] > 1]

    print("\n" + "="*70)
    print("  SCALAR / 1-D FIELDS")
    print("="*70)
    for _, row in scalars.iterrows():
        print(f"  {row['path']:<55}  {row['dtype']:<25}  cov={row['coverage_pct']}  sample={row['sample_values'][:50]}")

    print("\n" + "="*70)
    print("  MULTI-DIMENSIONAL ARRAYS")
    print("="*70)
    for _, row in arrays.iterrows():
        print(f"  {row['path']:<55}  {row['shape_pattern']:<20}  cov={row['coverage_pct']}")

    print(f"\n  Total unique paths : {len(df)}")
    print(f"  Scalar/1-D fields  : {len(scalars)}")
    print(f"  Multi-dim arrays   : {len(arrays)}")
    print(f"  Total .h5 files    : {len(h5_files):,}")
    print("\n  Done. Next: run 02_data_profiler.py\n")


# ─────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data",   default="./msd_data",
                        help="Root directory containing extracted .h5 files")
    parser.add_argument("--out",    default="./exploration_output",
                        help="Directory for output reports")
    parser.add_argument("--sample", type=int, default=50,
                        help="Number of .h5 files to inspect (default 50)")
    args = parser.parse_args()

    h5_files = sorted(Path(args.data).rglob("*.h5"))

    if not h5_files:
        print(f"\n  ERROR: No .h5 files found under {args.data}")
        print("  Make sure the MSD subset is extracted there.\n")
        return

    print(f"\n  Found {len(h5_files):,} .h5 files under {args.data}")

    df = build_schema(h5_files, args.sample)
    save_and_print(df, args.out, h5_files)


if __name__ == "__main__":
    main()
