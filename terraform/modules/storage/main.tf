# ============================================================
# modules/storage/main.tf
# Creates the raw data lake bucket with folder structure.
#
# gs://msd-lakehouse-pipeline-raw/
#   hdf5/          raw .h5 files
#   parquet/       Spark output
#   exploration/   profiler scripts and reports
# ============================================================

variable "project_id"       {}
variable "region"           {}
variable "sa_explore_email" {}

resource "google_storage_bucket" "raw" {
  name          = "${var.project_id}-raw"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  force_destroy = false

  uniform_bucket_level_access = true

  versioning {
    enabled = false
  }

  lifecycle_rule {
    condition {
      age = 90
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  labels = {
    project     = "polyphonic-etl"
    environment = "exploration"
    phase       = "1"
  }
}

# Give the explore service account full object access on this bucket
resource "google_storage_bucket_iam_member" "explore_rw" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.sa_explore_email}"
}

# Placeholder objects to make folder structure visible in GCS console
resource "google_storage_bucket_object" "prefix_hdf5" {
  name    = "hdf5/.keep"
  bucket  = google_storage_bucket.raw.name
  content = "placeholder"
}

resource "google_storage_bucket_object" "prefix_parquet" {
  name    = "parquet/.keep"
  bucket  = google_storage_bucket.raw.name
  content = "placeholder"
}

resource "google_storage_bucket_object" "prefix_exploration" {
  name    = "exploration/.keep"
  bucket  = google_storage_bucket.raw.name
  content = "placeholder"
}

output "raw_bucket_name" {
  value = google_storage_bucket.raw.name
}

output "raw_bucket_url" {
  value = "gs://${google_storage_bucket.raw.name}"
}
