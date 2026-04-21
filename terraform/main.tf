# ============================================================
# Polyphonic-ETL — Terraform Root
# Project : msd-lakehouse-pipeline
# Region  : europe-west2 (London)
#
# What this creates:
#   - GCS bucket (raw data lake)
#   - Compute Engine VM (bare OS, no software installed)
#   - Service account (least privilege)
#   - Firewall rules (SSH + JupyterLab port)
#
# What this does NOT do:
#   - Install any software on the VM
#   - Run any startup scripts
#   - Configure any GCP data services (BigQuery etc.)
#     Those come in Phase 2 after schema exploration.
# ============================================================

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ── Enable required GCP APIs ─────────────────────────────────

resource "google_project_service" "apis" {
  for_each = toset([
    "compute.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "bigquery.googleapis.com",
  ])

  project            = var.project_id
  service            = each.key
  disable_on_destroy = false
}

# ── Modules ──────────────────────────────────────────────────

module "iam" {
  source     = "./modules/iam"
  project_id = var.project_id

  depends_on = [google_project_service.apis]
}

module "storage" {
  source           = "./modules/storage"
  project_id       = var.project_id
  region           = var.region
  sa_explore_email = module.iam.sa_explore_email

  depends_on = [module.iam]
}

module "vm" {
  source           = "./modules/vm"
  project_id       = var.project_id
  region           = var.region
  zone             = var.zone
  machine_type     = var.machine_type
  sa_explore_email = module.iam.sa_explore_email

  depends_on = [module.storage]
}

module "bigquery" {
  source           = "./modules/bigquery"
  project_id       = var.project_id
  region           = var.region
  sa_explore_email = module.iam.sa_explore_email

  depends_on = [google_project_service.apis]
}
