output "instance_name" {
  value = google_compute_instance.dagster.name
}

output "internal_ip" {
  value = google_compute_instance.dagster.network_interface[0].network_ip
}

output "zone" {
  value = google_compute_instance.dagster.zone
}
