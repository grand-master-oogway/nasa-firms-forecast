output "url" {
  description = "Address of the map (opens through IAP)."
  value       = google_cloud_run_v2_service.map.uri
}

output "service_name" {
  value = google_cloud_run_v2_service.map.name
}

output "image_repository" {
  description = "Docker repository path for map images."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.web.repository_id}"
}
