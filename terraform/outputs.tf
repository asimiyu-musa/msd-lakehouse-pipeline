# ============================================================
# outputs.tf
# Values printed to your terminal after terraform apply
# ============================================================

output "vm_external_ip" {
  description = "External IP of the exploration VM"
  value       = module.vm.vm_external_ip
}

output "vm_name" {
  description = "VM name"
  value       = module.vm.vm_name
}

output "raw_bucket_name" {
  description = "GCS raw bucket name"
  value       = module.storage.raw_bucket_name
}

output "raw_bucket_url" {
  description = "GCS raw bucket URL"
  value       = module.storage.raw_bucket_url
}

output "sa_explore_email" {
  description = "Service account email attached to the VM"
  value       = module.iam.sa_explore_email
}

output "ssh_command" {
  description = "SSH into the VM via gcloud"
  value       = "gcloud compute ssh polyphonic-explore-vm --zone=europe-west2-b --project=msd-lakehouse-pipeline"
}

output "jupyterlab_url" {
  description = "JupyterLab URL (once installed on the VM)"
  value       = "http://${module.vm.vm_external_ip}:8888"
}

output "bigquery_dataset" {
  description = "BigQuery dataset ID"
  value       = module.bigquery.dataset_id
}

output "bigquery_console_url" {
  description = "BigQuery console URL"
  value       = module.bigquery.dataset_url
}
