# Polyphonic-ETL: High-Throughput HDF5 to Parquet Migration Engine

An end-to-end data pipeline built on GCP that ingests the Million Song Dataset (MSD),
transforms it through multiple layers, and serves music analytics on a live dashboard.

---

## Problem Statement

The Million Song Dataset is a freely available collection of audio features and metadata
for one million contemporary music tracks. The dataset is distributed as 280 GB of HDF5
files — one file per song — which is not directly queryable or analytically useful in
its raw form.

This project solves that problem by building a fully automated pipeline that:

- Ingests the raw HDF5 files using PySpark
- Cleans and transforms the data through a layered data warehouse
- Serves analytics on a dashboard answering two key questions:
  - How has the volume of recorded music changed over time (1927–2010)?
  - What is the distribution of musical keys across recorded music?

---

## Architecture

```
HDF5 Files (MSD)
      │
      ▼
PySpark Ingestion Job
      │
      ▼
GCS — Partitioned Parquet
      │
      ▼
BigQuery Raw Layer
  dim_song       (10,000 rows — 1M for full dataset)
  dim_artist     (3,888 rows)
  fact_song_tags (97,493 rows)
      │
      ▼
dbt Transformation Layers
  Staging      → views
  Intermediate → views
  Marts        → tables
      │
      ▼
Looker Studio Dashboard
  Tile 1: Songs released per year
  Tile 2: Musical key distribution
```

---

## Technology Stack

| Layer | Tool | Purpose |
|---|---|---|
| Infrastructure | Terraform | GCP resource provisioning |
| Compute | GCP Compute Engine (e2-standard-8) | VM for Spark and dbt |
| Orchestration | Kestra | Pipeline DAG and scheduling |
| Ingestion | PySpark 3.5.1 | HDF5 → Parquet → BigQuery |
| Data lake | GCS | Partitioned Parquet storage |
| Data warehouse | BigQuery | Partitioned and clustered tables |
| Transformation | dbt 1.11.8 | Staging → intermediate → marts |
| Dashboard | Looker Studio | Two-tile analytics dashboard |

---

## Dataset

- **Source**: Million Song Dataset (http://millionsongdataset.com)
- **Full size**: 280 GB, ~1 million songs
- **Test subset**: 1.8 GB, 10,000 songs
- **Format**: HDF5 — one `.h5` file per song
- **Key discovery**: Scalar fields are stored in compound datasets, not individual datasets.
  Fields are accessed as `f['analysis/songs'][0]['tempo']` not `f['/analysis/songs/tempo']`

---

## GCP Infrastructure (Terraform)

All infrastructure is defined as code in the `terraform/` folder.

**Resources created:**
- Compute Engine VM: `polyphonic-explore-vm` (e2-standard-8, 50 GB, Debian 12)
- GCS Bucket: `msd-lakehouse-pipeline-raw`
- BigQuery Dataset: `polyphonic_raw`
- Service Account: `polyphonic-explore-sa` (least privilege)
- Firewall rules: SSH (22), JupyterLab (8888), Kestra (8080)

```bash
cd terraform/
terraform init
terraform plan
terraform apply
```

---

## BigQuery Schema

### dim_song
One row per track. **Partitioned by year (1920–2010). Clustered by artist_id, musical_key.**

Partition rationale: 48.7% of songs have a known year. Dashboard decade filters benefit
from partition pruning — scanning one year partition instead of the full table.

Clustering rationale: Most dashboard queries filter by artist or musical key.
Clustering on these two columns means BigQuery scans only matching blocks.

### dim_artist
One row per unique artist. **Clustered by artist_id.**

### fact_song_tags
One row per artist × genre tag. **Clustered by artist_id, tag.**
Average 27.5 tags per artist. 97,493 rows for the 10,000-song subset.

### fact_segments (optional)
Per-segment audio features. Average 846 segments per song.
Not loaded in v1 — would be ~846M rows for the full dataset.

---

## Data Cleaning Rules (applied in PySpark)

| Field | Rule |
|---|---|
| All string fields | Decode bytes (utf-8), strip whitespace, empty → NULL |
| year = 0 | → NULL (51.3% of songs have unknown year) |
| tempo_bpm = 0 | → NULL |
| digital7_id = -1 | → NULL |
| musical_key = 0 | VALID — means C major, NOT null |
| song_hotness NaN | → NULL (43.8% missing) |
| danceability | DROPPED — always 0.0 in MSD public release |
| energy | DROPPED — always 0.0 in MSD public release |

---

## dbt Models

```
models/
├── staging/
│   ├── stg_dim_song.sql          view — key name mapping, decade derivation
│   ├── stg_dim_artist.sql        view — geo flag, null handling
│   └── stg_fact_song_tags.sql    view — empty tag filtering
├── intermediate/
│   ├── int_songs_enriched.sql    view — song + artist join, era + tempo buckets
│   └── int_artist_tags.sql       view — primary genre per artist
└── marts/
    ├── mart_songs_by_year.sql    table — 68 rows, dashboard tile 1
    ├── mart_key_distribution.sql table — 24 rows, dashboard tile 2
    └── mart_genre_popularity.sql table — top 50 genres
```

```bash
# On the VM with dbt-env activated
source ~/dbt-env/bin/activate
cd ~/dbt
dbt run
dbt test
```

---

## Kestra Orchestration

Kestra runs as a Docker container on the VM. The pipeline DAG has four steps:

```
Trigger (manual or scheduled)
    ↓
Step 1: Spark ingestion job
    ↓
Step 2: dbt run
    ↓
Step 3: dbt test
    ↓
Step 4: Summary log
```

```bash
cd ~/kestra
docker-compose up -d
```

Access the Kestra UI at `http://<VM_IP>:8080`

---

## Reproducing This Project

### Prerequisites
- GCP account with billing enabled
- Terraform >= 1.5 installed locally
- gcloud CLI installed and authenticated locally
- Docker and Docker Compose installed (on the VM — handled manually)

### Step 1 — Clone the repository
```bash
git clone https://github.com/YOUR_USERNAME/polyphonic-hdf5-spark.git
cd polyphonic-hdf5-spark
```

### Step 2 — Provision GCP infrastructure
```bash
cd terraform/
terraform init
terraform apply
```

### Step 3 — Connect to the VM
```bash
gcloud compute ssh polyphonic-explore-vm \
  --zone=europe-west2-b \
  --project=msd-lakehouse-pipeline
```

### Step 4 — Install dependencies on the VM
```bash
sudo apt-get update -y
sudo apt-get install -y openjdk-17-jdk-headless python3 python3-pip python3-venv docker.io docker-compose
pip3 install --break-system-packages pyspark==3.5.1 jupyterlab h5py pandas pyarrow numpy tabulate google-cloud-storage
echo 'export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64' >> ~/.bashrc
echo 'export PYSPARK_PYTHON=python3' >> ~/.bashrc
source ~/.bashrc
```

### Step 5 — Download the MSD subset
```bash
mkdir -p ~/msd_data
wget -O ~/msd_data/millionsongsubset.tar.gz \
  http://labrosa.ee.columbia.edu/~dpwe/tmp/millionsongsubset.tar.gz
tar -xzf ~/msd_data/millionsongsubset.tar.gz -C ~/msd_data/
```

### Step 6 — Download connector jars
```bash
mkdir -p ~/jars
wget -O ~/jars/gcs-connector-hadoop3-latest.jar \
  https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar
wget -O ~/jars/spark-bigquery-with-dependencies_2.12-0.36.1.jar \
  https://github.com/GoogleCloudDataproc/spark-bigquery-connector/releases/download/0.36.1/spark-bigquery-with-dependencies_2.12-0.36.1.jar
```

### Step 7 — Run Spark ingestion
```bash
python3 ~/notebooks/spark_ingest.py \
  --data    ~/msd_data \
  --bucket  msd-lakehouse-pipeline-raw \
  --project msd-lakehouse-pipeline \
  --dataset polyphonic_raw \
  --sample  0
```

### Step 8 — Set up dbt
```bash
python3 -m venv ~/dbt-env
source ~/dbt-env/bin/activate
pip install dbt-bigquery
mkdir -p ~/.dbt
cp ~/dbt/profiles.yml ~/.dbt/profiles.yml
cd ~/dbt
dbt run
dbt test
```

### Step 9 — Start Kestra
```bash
cd ~/kestra
docker-compose up -d
```

Open `http://<VM_IP>:8080`, load the flow from `kestra/flows/polyphonic_etl_pipeline.yml`
and trigger a run.

### Step 10 — View the dashboard
Open Looker Studio and connect to `msd-lakehouse-pipeline.polyphonic_raw_marts`.

---

## Dashboard

**Live dashboard**: https://datastudio.google.com/u/1/reporting/62d4ce41-239e-45d6-92ac-776f82d2a79f/page/a7cvF/edit

Two tiles:
- **Songs released per year** — temporal distribution from 1927 to 2010
- **Musical key distribution** — which keys dominate recorded music

---

## Repository Structure

```
polyphonic-hdf5-spark/
├── terraform/
│   ├── main.tf
│   ├── variables.tf
│   ├── outputs.tf
│   └── modules/
│       ├── iam/main.tf
│       ├── storage/main.tf
│       ├── vm/main.tf
│       └── bigquery/main.tf
├── explore/
│   ├── 01_schema_walker.py
│   ├── 02_data_profiler.py
│   └── 03_schema_to_relational.py
├── spark/
│   └── spark_ingest.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       ├── intermediate/
│       └── marts/
├── kestra/
│   ├── docker-compose.yml
│   ├── flows/
│   │   └── polyphonic_etl_pipeline.yml
│   └── scripts/
│       ├── run_spark.sh
│       └── run_dbt.sh
└── README.md
```

---

## Cost Estimate (exploration phase)

| Resource | Cost when running | Cost when stopped |
|---|---|---|
| e2-standard-8 VM | ~$0.27/hr | ~$0.004/hr |
| GCS bucket | ~$0.02/GB/month | same |
| BigQuery | $0 (free tier covers this scale) | same |


```bash
gcloud compute instances stop polyphonic-explore-vm \
  --zone=europe-west2-b --project=msd-lakehouse-pipeline
```

