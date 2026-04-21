# ============================================================
# modules/vm/main.tf
# Creates a bare Compute Engine VM.
# No startup script. No software installed.
# OS: Debian 12
# Machine: e2-standard-8 (8 vCPU, 32 GB RAM)
# Disk: 50 GB
#
# Software is installed manually after SSH-ing into the VM.
# ============================================================

variable "project_id"       {}
variable "region"           {}
variable "zone"             {}
variable "machine_type"     {}
variable "sa_explore_email" {}
variable "vm_disk_size_gb"  { default = 50 }

# ── Firewall: SSH ─────────────────────────────────────────────

resource "google_compute_firewall" "ssh" {
  name    = "allow-ssh-polyphonic"
  project = var.project_id
  network = "default"

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = ["0.0.0.0/0"]
  target_tags   = ["polyphonic-explore"]
  description   = "Allow SSH to the exploration VM"
}

# ── Firewall: JupyterLab ──────────────────────────────────────

resource "google_compute_firewall" "jupyterlab" {
  name    = "allow-jupyterlab"
  project = var.project_id
  network = "default"

  allow {
    protocol = "tcp"
    ports    = ["8888"]
  }

  source_ranges = ["0.0.0.0/0"]
  target_tags   = ["polyphonic-explore"]
  description   = "Allow JupyterLab access on port 8888"
}

# ── Compute Engine VM ─────────────────────────────────────────

resource "google_compute_instance" "explore" {
  name         = "polyphonic-explore-vm"
  project      = var.project_id
  zone         = var.zone
  machine_type = var.machine_type

  tags = ["polyphonic-explore"]

  boot_disk {
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = var.vm_disk_size_gb
      type  = "pd-balanced"
    }
  }

  network_interface {
    network = "default"
    access_config {}
  }

  service_account {
    email  = var.sa_explore_email
    scopes = ["cloud-platform"]
  }

  # No metadata block — no startup script
  # VM boots clean with only the Debian 12 OS

  allow_stopping_for_update = true

  labels = {
    project     = "polyphonic-etl"
    environment = "exploration"
    phase       = "1"
  }
}

output "vm_external_ip" {
  value = google_compute_instance.explore.network_interface[0].access_config[0].nat_ip
}

output "vm_name" {
  value = google_compute_instance.explore.name
}
