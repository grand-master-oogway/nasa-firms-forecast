output "map_key_secret_id" {
  value = google_secret_manager_secret.map_key.secret_id
}

output "alert_smtp_secret_id" {
  value = google_secret_manager_secret.alert_smtp.secret_id
}
