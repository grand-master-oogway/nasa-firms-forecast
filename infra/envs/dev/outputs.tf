output "buckets" {
  value = module.storage.bucket_names
}

output "service_accounts" {
  value = module.iam.service_account_emails
}

output "bigquery" {
  value = {
    datasets                   = module.bigquery.datasets
    tables                     = module.bigquery.tables
    connection_service_account = module.bigquery.connection_service_account
  }
}

output "map_key_secret_id" {
  value = module.secrets.map_key_secret_id
}

output "dagster_vm" {
  value = { name = module.vm.instance_name, zone = module.vm.zone }
}

# Values to set as GitHub Actions repository variables (Settings > Secrets and variables > Actions > Variables).
output "github_variables" {
  value = {
    GCP_PROJECT_ID         = var.project_id
    WIF_PROVIDER           = module.github_oidc.provider_name
    DEPLOY_SERVICE_ACCOUNT = module.iam.service_account_emails["deploy"]
    WIF_SERVICE_ACCOUNT    = module.iam.service_account_emails["plan"]
    APPLY_SERVICE_ACCOUNT  = module.iam.service_account_emails["apply"]
    TF_STATE_BUCKET        = var.state_bucket
  }
}

output "train_vm" {
  value = { name = module.train_vm.instance_name, zone = module.train_vm.zone }
}

output "mlflow_tracking_uri" {
  description = "From the training VM; from the laptop, tunnel port 5000 through IAP and use http://localhost:5000."
  value       = "http://${module.vm.internal_ip}:5000"
}

output "map_url" {
  description = "Web map address (opens through IAP)."
  value       = module.map.url
}

output "map_image_repository" {
  value = module.map.image_repository
}
