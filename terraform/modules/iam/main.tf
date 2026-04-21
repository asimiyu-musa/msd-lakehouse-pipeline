# ============================================================
# modules/iam/main.tf
# Creates the service account the VM will run as.
# Permissions are intentionally minimal for Phase 1.
# ============================================================

variable "project_id" {}

resource "google_service_account" "explore" {
  project      = var.project_id
  account_id   = "polyphonic-explore-sa"
  display_name = "Polyphonic ETL — Exploration VM"
  description  = "Service account for the exploration VM. Read/write GCS raw bucket only."
}

# Write logs to Cloud Logging
resource "google_project_iam_member" "logging" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.explore.email}"
}

# Write metrics to Cloud Monitoring
resource "google_project_iam_member" "monitoring" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.explore.email}"
}

# Run BigQuery jobs (needed to load data into BQ from Spark)
resource "google_project_iam_member" "bq_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.explore.email}"
}

# Read BigQuery metadata (needed by Spark BQ connector)
resource "google_project_iam_member" "bq_metadata_viewer" {
  project = var.project_id
  role    = "roles/bigquery.metadataViewer"
  member  = "serviceAccount:${google_service_account.explore.email}"
}

output "sa_explore_email" {
  value = google_service_account.explore.email
}
