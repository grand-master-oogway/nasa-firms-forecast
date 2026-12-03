output "instance_name" {
  value = google_compute_instance.train.name
}

output "zone" {
  value = google_compute_instance.train.zone
}
